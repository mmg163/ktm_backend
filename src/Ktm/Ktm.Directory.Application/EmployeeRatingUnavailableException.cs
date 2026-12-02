namespace Ktm.Directory.Application;

/// <summary>Источник рейтинга временно не может предоставить запрошенные данные.</summary>
public sealed class EmployeeRatingUnavailableException(Exception? innerException = null)
    : Exception("The employee rating source is unavailable.", innerException);
