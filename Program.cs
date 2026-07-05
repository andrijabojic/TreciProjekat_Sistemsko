using TreciProjekat_Sistemsko;
using DotNetEnv;
using Akka.Actor;
using Akka.Configuration;

Env.Load();
var builder = WebApplication.CreateBuilder(args);

var config = ConfigurationFactory.ParseString(@"
    akka.actor.deployment {
        /book-processor {
            dispatcher = akka.actor.default-dispatcher
        }
    }
    akka.actor.default-dispatcher {
        type = Dispatcher
        throughput = 10
    }
");

var system = ActorSystem.Create("BookSystem", config);

builder.Services.AddSingleton<ActorSystem>(system);
builder.Services.AddHttpClient<BookApiService>();
builder.Services.AddSingleton<Server>();

var app = builder.Build();

var lifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();
lifetime.ApplicationStopping.Register(async () => {
    await system.Terminate();
    Console.WriteLine("Sistem uspesno ugasen.");
});

app.MapGet("/process/{author}", async (string author, Server server) => 
{
    await server.TriggerProcessingAsync(author);
    
    var stats = await server.GetStatsAsync(author);
    
    return Results.Ok(stats); 
});

app.Run();