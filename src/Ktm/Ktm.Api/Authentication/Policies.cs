namespace Ktm.Api.Authentication;

public static class Policies
{
    public const string PasswordSetup = nameof(PasswordSetup);
    public const string AnyUser = nameof(AnyUser);
    public const string EmployeeRead = nameof(EmployeeRead);
    public const string EmployeeSearch = nameof(EmployeeSearch);
    public const string EmployeeWrite = nameof(EmployeeWrite);
    public const string OrgRead = nameof(OrgRead);
    public const string OperationsRead = nameof(OperationsRead);
    public const string EventsRead = nameof(EventsRead);
    public const string IncidentRead = nameof(IncidentRead);
    public const string IncidentDispute = nameof(IncidentDispute);
    public const string IncidentMessage = nameof(IncidentMessage);
    public const string IncidentRespond = nameof(IncidentRespond);
    public const string RulesRead = nameof(RulesRead);
    public const string RulesWrite = nameof(RulesWrite);
    public const string ReportsRead = nameof(ReportsRead);
    public const string AdminOnly = nameof(AdminOnly);
    public const string WorkplaceZonesRead = nameof(WorkplaceZonesRead);
    public const string BindingRead = nameof(BindingRead);
}
