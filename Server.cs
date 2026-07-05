namespace TreciProjekat_Sistemsko;

using Akka.Actor;
using System.Reactive.Linq;
using System.Collections.Concurrent;

public class Server
{
    private readonly BookApiService _apiService;
    private readonly ActorSystem _system;
    private readonly ConcurrentDictionary<string, bool> _pollingTrackers = new();

    public Server(BookApiService apiService, ActorSystem system)
    {
        _apiService = apiService;
        _system = system;
    }

    private IActorRef GetOrCreateActor(string author)
    {
        var actorName = $"processor-{Uri.EscapeDataString(author)}";
        
        try
        {
            return _system.ActorOf(Props.Create(() => new BookActor()), actorName);
        }
        catch (Akka.Actor.InvalidActorNameException)
        {
            return _system.ActorSelection($"/user/{actorName}").ResolveOne(TimeSpan.FromMilliseconds(500)).Result;
        }
    }

    public async Task TriggerProcessingAsync(string author)
    {
        await RunSingleUpdateAsync(author);

        if (_pollingTrackers.TryAdd(author, true))
        {
            StartPeriodicPolling(author);
        }
    }

    private async Task RunSingleUpdateAsync(string author)
    {
        var actor = GetOrCreateActor(author);
        var tcs = new TaskCompletionSource<bool>();

        _apiService.GetBooks(author).Subscribe(
            book => actor.Tell(new ProcessBook(book)),
            ex => { Console.WriteLine($"Greška: {ex.Message}"); tcs.SetResult(false); },
            () => tcs.SetResult(true)
        );

        await tcs.Task;
    }

    public void StartPeriodicPolling(string author)
    {
        _apiService.GetBooksPeriodically(author, TimeSpan.FromMinutes(5))
            .Subscribe(book => GetOrCreateActor(author).Tell(new ProcessBook(book)));
    }

    public async Task<object> GetStatsAsync(string author)
    {
        var actor = GetOrCreateActor(author);
        return await actor.Ask<object>(new GetStats(), TimeSpan.FromSeconds(5));
    }
}