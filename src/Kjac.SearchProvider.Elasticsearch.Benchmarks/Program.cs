// See https://aka.ms/new-console-template for more information

using Kjac.SearchProvider.Elasticsearch.DependencyInjection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Umbraco.Cms.Core.Sync;

var applicationBuilder = Host.CreateApplicationBuilder();

applicationBuilder.Logging.AddConsole().SetMinimumLevel(LogLevel.Warning);

applicationBuilder.Configuration.AddJsonFile("appsettings.json");

applicationBuilder.Services
    .AddElasticsearch(applicationBuilder.Configuration)
    .AddSingleton<IServerRoleAccessor, SingleServerRoleAccessor>()
    .AddTransient<Benchmarker>();

var host = applicationBuilder.Build();
await host.Services.GetRequiredService<Benchmarker>().RunAsync();
