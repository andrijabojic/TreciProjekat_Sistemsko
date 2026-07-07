namespace TreciProjekat_Sistemsko;

using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Reactive.Concurrency;
using System.Reactive.Linq;
using Microsoft.Extensions.Configuration;
using Newtonsoft.Json.Linq;

public class BookApiService
{
    private readonly HttpClient _httpClient;
    private readonly string? _apiKey;

    public BookApiService(HttpClient httpClient, IConfiguration configuration)
    {
        _httpClient = httpClient;
        if (!_httpClient.DefaultRequestHeaders.Contains("User-Agent"))
        {
            _httpClient.DefaultRequestHeaders.Add("User-Agent", "Mozilla/5.0");
        }
        _apiKey = configuration["API_KEY"];
    }

    public IObservable<BookDto> GetBooksPeriodically(string author, TimeSpan interval)
    {
        return Observable.Defer(() => 
            Observable.Interval(interval, TaskPoolScheduler.Default)
                      .SelectMany(_ => GetBooks(author))
        ).Retry();
    }
    
    public IObservable<BookDto> GetBooks(string author)
    {
        Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] [POLLING] Pokrećem osvežavanje podataka za autora: {author}");
        string url = $"https://www.googleapis.com/books/v1/volumes?q=inauthor:{Uri.EscapeDataString(author)}&key={_apiKey}";

        return Observable.FromAsync(() => _httpClient.GetStringAsync(url))
            .SubscribeOn(TaskPoolScheduler.Default)
            .Select(json => ParseJson(json))
            .SelectMany(list => list)
            .Retry(3)
            .Catch<BookDto, Exception>(ex => {
                Console.WriteLine($"[ERROR] API greška za autora {author}: {ex.Message}");
                return Observable.Empty<BookDto>();
            });
    }
    public List<BookDto> ParseJson(string json)
    {
        var list = new List<BookDto>();
        
        JObject root = JObject.Parse(json);
        
        var items = root["items"] as JArray;
        
        if (items != null)
        {
            foreach (var item in items)
            {
                var title = item["volumeInfo"]?["title"]?.ToString() ?? "Bez naslova";
                var description = item["volumeInfo"]?["description"]?.ToString() ?? "Bez opisa";
                
                list.Add(new BookDto(title, description));
            }
        }
        
        return list;
    }
}

