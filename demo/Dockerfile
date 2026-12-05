# Builds the demo app (tools/LunaLink.Demo) against the LunaLink sources in this repository.
# Build context: the repository root (see docker-compose.yml).
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY LunaLink.csproj ./
COPY tools/LunaLink.Demo/LunaLink.Demo.csproj tools/LunaLink.Demo/
RUN dotnet restore tools/LunaLink.Demo/LunaLink.Demo.csproj
COPY *.cs icon.png README.md ./
COPY tools/LunaLink.Demo/ tools/LunaLink.Demo/
RUN dotnet publish tools/LunaLink.Demo/LunaLink.Demo.csproj -c Release --no-restore -o /app

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
ENV DEMO_DATA_DIR=/data
ENTRYPOINT ["dotnet", "lunalink-demo.dll"]
