using System.Net.Mail;
using System.Text.Json;

namespace Ktm.Api.Access;

public static class EmployeeRequestValidation
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static Dictionary<string, string[]> ValidateCreate(CreateEmployeeRequest request, DateOnly today)
    {
        var errors = new Dictionary<string, string[]>();
        ValidateRequiredText(request.LastName, 100, "lastName", errors);
        ValidateRequiredText(request.FirstName, 100, "firstName", errors);
        ValidateLength(request.MiddleName, 100, "middleName", errors);
        ValidateLength(request.TabNumber, 20, "tabNumber", errors);
        ValidateLength(request.PositionTitle, 100, "positionTitle", errors);
        ValidateGuid(request.DepartmentId, "departmentId", errors, required: true);
        ValidateGuid(request.JobRoleId, "jobRoleId", errors);
        ValidateGuid(request.ScheduleId, "scheduleId", errors);
        ValidateHrStatus(request.HrStatus, errors);
        ValidateProfile(request.Profile, today, errors);
        if (request.Identifiers is { } identifiers)
        {
            if (identifiers.Count > 4)
                errors["identifiers"] = ["Допустимо не более четырёх идентификаторов."];
            else
                ValidateIdentifiers(identifiers, errors);
        }
        return errors;
    }

    public static bool TryParsePatch(
        JsonElement json, DateOnly today, out EmployeePatch? patch, out Dictionary<string, string[]> errors)
    {
        errors = new Dictionary<string, string[]>();
        patch = null;
        if (json.ValueKind != JsonValueKind.Object)
        {
            errors["body"] = ["Ожидается объект JSON."];
            return false;
        }

        UpdateEmployeeRequest request;
        try
        {
            request = json.Deserialize<UpdateEmployeeRequest>(JsonOptions)!;
        }
        catch (JsonException exception)
        {
            var field = exception.Path is { Length: > 2 } path ? path[2..] : "body";
            errors[field] = ["Некорректный тип или формат поля."];
            return false;
        }

        var fields = json.EnumerateObject().Select(property => property.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var profile = json.EnumerateObject().LastOrDefault(property => property.Name.Equals("profile", StringComparison.OrdinalIgnoreCase));
        var profileFields = request.Profile is not null
            ? profile.Value.EnumerateObject().Select(property => property.Name).ToHashSet(StringComparer.OrdinalIgnoreCase)
            : new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (fields.Contains("lastName"))
            ValidateRequiredText(request.LastName, 100, "lastName", errors);
        if (fields.Contains("firstName"))
            ValidateRequiredText(request.FirstName, 100, "firstName", errors);
        if (fields.Contains("hrStatus"))
            ValidateHrStatus(request.HrStatus, errors);
        if (fields.Contains("hasThinClient") && !request.HasThinClient.HasValue)
            errors["hasThinClient"] = ["Поле не может быть null."];
        if (fields.Contains("isPilot") && !request.IsPilot.HasValue)
            errors["isPilot"] = ["Поле не может быть null."];
        if (fields.Contains("expectedUpdatedAt"))
        {
            var timestamp = json.EnumerateObject().Last(property =>
                property.Name.Equals("expectedUpdatedAt", StringComparison.OrdinalIgnoreCase)).Value;
            if (!request.ExpectedUpdatedAt.HasValue || !HasExplicitOffset(timestamp.GetString()!))
                errors["expectedUpdatedAt"] = ["Ожидается дата и время со смещением."];
        }
        if (fields.Contains("identifiers"))
            errors["identifiers"] = ["Используйте отдельный маршрут для идентификаторов."];

        ValidateLength(request.MiddleName, 100, "middleName", errors);
        ValidateLength(request.TabNumber, 20, "tabNumber", errors);
        ValidateLength(request.PositionTitle, 100, "positionTitle", errors);
        ValidateGuid(request.DepartmentId, "departmentId", errors);
        ValidateGuid(request.JobRoleId, "jobRoleId", errors);
        ValidateGuid(request.ScheduleId, "scheduleId", errors);
        ValidateProfile(request.Profile, today, errors);
        if (errors.Count != 0)
            return false;

        patch = new EmployeePatch(request, fields, profileFields);
        return true;
    }

    public static Dictionary<string, string[]> ValidateIdentifier(EmployeeIdentifierInput request)
    {
        var errors = new Dictionary<string, string[]>();
        ValidateIdentifier(request, "", errors);
        return errors;
    }

    public static Dictionary<string, string[]> ValidateArchive(ArchiveEmployeeRequest request)
    {
        var errors = new Dictionary<string, string[]>();
        if (!request.DismissedAt.HasValue)
            errors["dismissedAt"] = ["Требуется дата выбытия."];
        ValidateRequiredText(request.Reason, 1000, "reason", errors);
        return errors;
    }

    public static Dictionary<string, string[]> ValidateDuplicate(MarkEmployeeDuplicateRequest request)
    {
        var errors = new Dictionary<string, string[]>();
        ValidateGuid(request.DuplicateOfId, "duplicateOfId", errors, required: true);
        return errors;
    }

    private static bool HasExplicitOffset(string timestamp) =>
        timestamp.EndsWith('Z') || (timestamp.Length > 6 && timestamp[^6] is '+' or '-' && timestamp[^3] == ':');

    private static void ValidateProfile(EmployeeProfileInput? profile, DateOnly today, Dictionary<string, string[]> errors)
    {
        if (profile is null)
            return;

        if (profile.HireDate > today.AddYears(1))
            errors["profile.hireDate"] = ["Дата приёма может быть не более чем на год в будущем."];
        ValidateLength(profile.WorkEmail, 100, "profile.workEmail", errors);
        if (profile.WorkEmail is { } email && (!MailAddress.TryCreate(email, out var address) || address.Address != email))
            errors["profile.workEmail"] = ["Некорректный адрес электронной почты."];
        ValidateLength(profile.WorkPhone, 100, "profile.workPhone", errors);
        ValidateLength(profile.Workplace, 200, "profile.workplace", errors);
        ValidateLength(profile.Note, 1000, "profile.note", errors);
        ValidateGuid(profile.SupervisorEmployeeId, "profile.supervisorEmployeeId", errors);
        if (profile.Extra is { } extra && extra.Any(pair =>
                pair.Key.Length == 0 || !pair.Key.All(char.IsAsciiLetter) || pair.Value is null))
            errors["profile.extra"] = ["Ключи должны состоять из латинских букв, значения должны быть строками."];
    }

    private static void ValidateIdentifiers(IReadOnlyList<EmployeeIdentifierInput?> identifiers, Dictionary<string, string[]> errors)
    {
        var sources = new HashSet<string>(StringComparer.Ordinal);
        for (var index = 0; index < identifiers.Count; index++)
        {
            var field = $"identifiers[{index}]";
            var identifier = identifiers[index];
            if (identifier is null)
            {
                errors[field] = ["Ожидается объект идентификатора."];
                continue;
            }

            ValidateIdentifier(identifier, field + ".", errors);
            if (identifier.Source is { } source && !sources.Add(source))
                errors[field + ".source"] = ["Допустим один идентификатор каждого источника."];
        }
    }

    private static void ValidateIdentifier(EmployeeIdentifierInput identifier, string prefix, Dictionary<string, string[]> errors)
    {
        if (identifier.Source is not ("skud" or "cv" or "1c-do" or "isecure"))
            errors[prefix + "source"] = ["Неизвестный источник идентификатора."];
        if (string.IsNullOrWhiteSpace(identifier.ExternalId))
            errors[prefix + "externalId"] = ["Требуется внешний идентификатор."];
    }

    private static void ValidateHrStatus(string? value, Dictionary<string, string[]> errors)
    {
        if (value is not ("working" or "vacation" or "business_trip" or "sick" or "maternity"))
            errors["hrStatus"] = ["Недопустимый кадровый статус."];
    }

    private static void ValidateRequiredText(string? value, int maximum, string field, Dictionary<string, string[]> errors)
    {
        if (string.IsNullOrWhiteSpace(value))
            errors[field] = ["Поле обязательно."];
        else
            ValidateLength(value, maximum, field, errors);
    }

    private static void ValidateLength(string? value, int maximum, string field, Dictionary<string, string[]> errors)
    {
        if (value?.Length > maximum)
            errors[field] = [$"Допустимо не более {maximum} символов."];
    }

    private static void ValidateGuid(Guid? value, string field, Dictionary<string, string[]> errors, bool required = false)
    {
        if (value == Guid.Empty || (required && !value.HasValue))
            errors[field] = ["Требуется непустой UUID."];
    }
}

/// <summary>Разобранный PATCH с исходным присутствием полей.</summary>
public sealed record EmployeePatch(UpdateEmployeeRequest Request, IReadOnlySet<string> Fields, IReadOnlySet<string> ProfileFields);
