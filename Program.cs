using TreciProjekat_Sistemsko;

using DotNetEnv;

Env.Load();
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddHttpClient<BookApiService>();
builder.Services.AddSingleton<Server>();

using IHost host = builder.Build();

var server = host.Services.GetRequiredService<Server>();
server.Start();