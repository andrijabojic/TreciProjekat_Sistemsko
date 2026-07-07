namespace TreciProjekat_Sistemsko;

using Akka.Actor;

public class BookActor : ReceiveActor
{
    private readonly List<ProcessedBook> _books = new();

    public BookActor()
    {
        
        Context.SetReceiveTimeout(TimeSpan.FromMinutes(3));

        Receive<ReceiveTimeout>(_ =>
        {
            Console.WriteLine($"TTL istekao za aktor: {Self.Path.Name}.");
            Context.Stop(Self);
        });
        Receive<ProcessBook>(msg =>
        {
            Task.Run(() => {
                var description = msg.Book.Description ?? "Bez opisa";
                var words = description.Split(new[] { ' ', '.', ',', '!', '?' }, StringSplitOptions.RemoveEmptyEntries);
                int capitalWords = words.Count(w => w.Length > 0 && char.IsUpper(w[0]));
                int uniqueWords = words.Select(w => w.ToLower()).Distinct().Count();
                
                return new ProcessedBook(msg.Book.Title, capitalWords, uniqueWords);
            }).PipeTo(Self); 
        });

        Receive<ProcessedBook>(processed =>
        {
            if (!_books.Any(b => b.Title == processed.Title))
            {
                _books.Add(processed);
                Console.WriteLine($"Obrađeno: {processed.Title}");
            }
            else
            {
                Console.WriteLine($"Knjiga '{processed.Title}' je vec u memoriji.");
            }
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