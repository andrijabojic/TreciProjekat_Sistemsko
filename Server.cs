namespace TreciProjekat_Sistemsko;

public class Server
{
    private readonly BookApiService _apiService;

    public Server(BookApiService apiService)
    {
        _apiService = apiService;
    }

    public void Start()
    {
        Console.WriteLine("Unesite ime autora:");

        while (true)
        {
            string? input = Console.ReadLine();

            if (string.IsNullOrWhiteSpace(input) || input.ToLower() == "exit") 
                break;

            _apiService.GetBooks(input).Subscribe(
                book => Console.WriteLine($"{book.Title}, opis: {book.Description}\n"),
                ex => Console.WriteLine($"Greska: {ex.Message}")
            );
        }
    }
}