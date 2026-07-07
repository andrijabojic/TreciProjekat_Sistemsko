namespace TreciProjekat_Sistemsko;

using Akka.Actor;
using System.Reactive.Linq;
using System.Collections.Concurrent;

public class Server
{
    private readonly BookApiService _apiService;
    private readonly ActorSystem _system;
    private readonly ConcurrentDictionary<string, bool> _pollingTrackers = new();

    private readonly ConcurrentDictionary<string, IDisposable> _pollingSubscriptions = new();

    public Server(BookApiService apiService, ActorSystem system)
    {
        _apiService = apiService;
        _system = system;
    }

    private IActorRef GetOrCreateActor(string author)
    {
        var actorName = $"aktor-{Uri.EscapeDataString(author)}";
        var actorSelection = _system.ActorSelection($"/user/{actorName}");

        try 
        {
            return actorSelection.ResolveOne(TimeSpan.FromMilliseconds(100)).Result;
        }
        catch (AggregateException) 
        {
            return _system.ActorOf(Props.Create(() => new BookActor()), actorName);
        }
    }

    public async Task TriggerProcessingAsync(string author)
    {
        var actorName = $"aktor-{Uri.EscapeDataString(author)}";
        var actorSelection = _system.ActorSelection($"/user/{actorName}");

        IActorRef? actor = null;
        try
        {
            actor = await actorSelection.ResolveOne(TimeSpan.FromMilliseconds(100));
        }
        catch (ActorNotFoundException)
        {
            Console.WriteLine($"Kreira se aktor za '{author}'.");
        }

        if (actor != null)
        {
            Console.WriteLine($"Aktor za '{author}' vec postoji.");
        }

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
            ex => { Console.WriteLine($"Greska: {ex.Message}"); tcs.SetResult(false); },
            () => tcs.SetResult(true)
        );

        await tcs.Task;
    }

    public void StartPeriodicPolling(string author)
    {
        var subscription = _apiService.GetBooksPeriodically(author, TimeSpan.FromMinutes(1))
            .Take(TimeSpan.FromMinutes(2))
            .Subscribe(
                book => GetOrCreateActor(author).Tell(new ProcessBook(book)),
                () => StopPolling(author)
            );
        
        _pollingSubscriptions.TryAdd(author, subscription);
    }

    public void StopPolling(string author)
    {
        if (_pollingSubscriptions.TryRemove(author, out var subscription))
        {
            subscription.Dispose();
            Console.WriteLine($"Polling prekinut za autora: {author}. Aktor će se ugasiti za 3 minuta.");
        }
    }
    public async Task<object> GetStatsAsync(string author)
    {
        var actor = GetOrCreateActor(author);
        return await actor.Ask<object>(new GetStats(), TimeSpan.FromSeconds(5));
    }
}