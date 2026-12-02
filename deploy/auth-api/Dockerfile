FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/Ktm/ src/Ktm/
COPY docs/api/ docs/api/
RUN dotnet publish src/Ktm/Ktm.Api/Ktm.Api.csproj -c Release -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
COPY deploy/auth-api/entrypoint.sh /entrypoint.sh
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["sh", "/entrypoint.sh"]