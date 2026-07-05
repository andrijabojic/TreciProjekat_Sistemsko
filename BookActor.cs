namespace TreciProjekat_Sistemsko;

using Akka.Actor;

public class BookActor : ReceiveActor
{
    private readonly List<ProcessedBook> _books = new();

    protected override SupervisorStrategy SupervisorStrategy() =>
    new OneForOneStrategy(
        maxNrOfRetries: 10,
        withinTimeRange: TimeSpan.FromMinutes(1),
        decider: Decider.From(ex => 
        {
            return Directive.Restart;
        }));
    public BookActor()
    {
        Receive<ProcessBook>(msg =>
        {
            var description = msg.Book.Description ?? throw new ArgumentNullException("Description is null");
            
            var words = description.Split(new[] { ' ', '.', ',', '!', '?' }, StringSplitOptions.RemoveEmptyEntries);
            int capitalWords = words.Count(w => w.Length > 0 && char.IsUpper(w[0]));

            int uniqueWords = words.Select(w => w.ToLower()).Distinct().Count();

            _books.Add(new ProcessedBook(msg.Book.Title, capitalWords, uniqueWords));
            Console.WriteLine($"Aktor obradio: {msg.Book.Title}");
        });

        Receive<GetStats>(_ =>
        {
            var sorted = _books.OrderByDescending(b => b.CapitalWords + b.UniqueWords).ToList();

            Console.WriteLine($"\n--- STATISTIKA (Ukupno knjiga: {sorted.Count}) ---");
            foreach (var b in sorted)
            {
                Console.WriteLine($"{b.Title} | Velika slova: {b.CapitalWords} | Jedinstvene: {b.UniqueWords}");
            }
            
            Sender.Tell(sorted);
        });
    }
}
public record ProcessedBook(string Title, int CapitalWords, int UniqueWords);