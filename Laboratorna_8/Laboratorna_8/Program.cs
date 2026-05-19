using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;

namespace TextSearchDataFlow
{
    public class FileSearchTask
    {
        public string FilePath { get; set; } = "";
        public string SearchText { get; set; } = "";
    }

    public class FileSearchResult
    {
        public string FileName { get; set; } = "";
        public long OccurrencesCount { get; set; }
        public List<long> LineNumbers { get; set; } = new List<long>();
    }

    internal class Program
    {
        private static readonly object ConsoleLock = new object();

        static async Task Main()
        {
            Console.InputEncoding = Encoding.UTF8;
            Console.OutputEncoding = Encoding.UTF8;

            Console.WriteLine();

            Console.Write("Введіть шлях до каталогу з текстовими файлами: ");
            string? directoryPath = Console.ReadLine();

            while (string.IsNullOrWhiteSpace(directoryPath) || !Directory.Exists(directoryPath))
            {
                Console.WriteLine("Каталог не знайдено. Спробуйте ще раз.");
                Console.Write("Введіть шлях до каталогу з текстовими файлами: ");
                directoryPath = Console.ReadLine();
            }

            string[] files = Directory.GetFiles(directoryPath, "*.txt", SearchOption.TopDirectoryOnly);

            if (files.Length == 0)
            {
                Console.WriteLine("У цьому каталозі немає текстових файлів з розширенням .txt");
                return;
            }

            Console.WriteLine();
            Console.WriteLine($"Знайдено текстових файлів: {files.Length}");
            Console.WriteLine("Для виходу введіть Q.");
            Console.WriteLine();

            while (true)
            {
                Console.Write("Введіть рядок або речення для пошуку: ");
                string? searchText = Console.ReadLine();

                if (string.Equals(searchText, "Q", StringComparison.OrdinalIgnoreCase))
                {
                    Console.WriteLine("Програму завершено.");
                    break;
                }

                if (string.IsNullOrWhiteSpace(searchText))
                {
                    Console.WriteLine("Рядок для пошуку не може бути порожнім.");
                    Console.WriteLine();
                    continue;
                }

                searchText = searchText.Trim();

                Console.WriteLine();
                Console.WriteLine($"Пошук рядка: \"{searchText}\"");
                Console.WriteLine();

                ConcurrentBag<FileSearchResult> results = new ConcurrentBag<FileSearchResult>();

                var searchBlock = new ActionBlock<FileSearchTask>(
                    async task =>
                    {
                        FileSearchResult result = await SearchInFileAsync(
                            task.FilePath,
                            task.SearchText);

                        results.Add(result);
                    },
                    new ExecutionDataflowBlockOptions
                    {
                        MaxDegreeOfParallelism = files.Length
                    });

                foreach (string file in files)
                {
                    await searchBlock.SendAsync(new FileSearchTask
                    {
                        FilePath = file,
                        SearchText = searchText
                    });
                }

                searchBlock.Complete();
                await searchBlock.Completion;

                Console.WriteLine();
                Console.WriteLine("Результати пошуку:");

                foreach (FileSearchResult result in results)
                {
                    Console.WriteLine($"{result.FileName} - кількість входжень: {result.OccurrencesCount}");

                    if (result.LineNumbers.Count > 0)
                    {
                        Console.WriteLine($"Знайдено у рядках: {string.Join(", ", result.LineNumbers)}");
                    }
                    else
                    {
                        Console.WriteLine("Рядків із входженнями не знайдено");
                    }

                    Console.WriteLine();
                }

                Console.WriteLine("Пошук завершено.");
                Console.WriteLine();
            }
        }

        private static async Task<FileSearchResult> SearchInFileAsync(string filePath, string searchText)
        {
            string fileName = Path.GetFileName(filePath);

            long totalLines = await CountLinesAsync(filePath);

            if (totalLines == 0)
            {
                lock (ConsoleLock)
                {
                    Console.WriteLine($"{fileName} — файл порожній, оброблено 100%");
                }

                return new FileSearchResult
                {
                    FileName = fileName,
                    OccurrencesCount = 0,
                    LineNumbers = new List<long>()
                };
            }

            long currentLine = 0;
            long occurrencesCount = 0;

            List<long> lineNumbers = new List<long>(); 
            DateTime lastProgressUpdate = DateTime.Now;

            using StreamReader reader = new StreamReader(filePath, Encoding.UTF8, detectEncodingFromByteOrderMarks: true);

            string? line;

            lock (ConsoleLock)
            {
                Console.WriteLine($"{fileName} — оброблено 0% (рядок 0 з {totalLines})");
            }

            while ((line = await reader.ReadLineAsync()) != null)
            {
                currentLine++;

                int occurrencesInCurrentLine = CountOccurrences(line, searchText);

                if (occurrencesInCurrentLine > 0)
                {
                    lineNumbers.Add(currentLine);
                    occurrencesCount += occurrencesInCurrentLine;
                }

                await Task.Delay(1);

                if ((DateTime.Now - lastProgressUpdate).TotalMilliseconds >= 500)
                {
                    double progress = (double)currentLine / totalLines * 100;

                    lock (ConsoleLock)
                    {
                        Console.WriteLine(
                            $"{fileName} — оброблено {progress:F0}% " +
                            $"(рядок {currentLine} з {totalLines})");
                    }

                    lastProgressUpdate = DateTime.Now;
                }
            }

            lock (ConsoleLock)
            {
                Console.WriteLine($"{fileName} — оброблено 100% (рядок {totalLines} з {totalLines})");
            }

            return new FileSearchResult
            {
                FileName = fileName,
                OccurrencesCount = occurrencesCount,
                LineNumbers = lineNumbers
            };
        }

        private static async Task<long> CountLinesAsync(string filePath)
        {
            long linesCount = 0;

            using StreamReader reader = new StreamReader(filePath, Encoding.UTF8, detectEncodingFromByteOrderMarks: true);

            while (await reader.ReadLineAsync() != null)
            {
                linesCount++;
            }

            return linesCount;
        }

        private static int CountOccurrences(string line, string searchText)
        {
            if (string.IsNullOrEmpty(line) || string.IsNullOrEmpty(searchText))
            {
                return 0;
            }

            int count = 0;
            int index = 0;

            while (true)
            {
                int foundIndex = line.IndexOf(
                    searchText,
                    index,
                    StringComparison.CurrentCultureIgnoreCase);

                if (foundIndex == -1)
                {
                    break;
                }

                count++;

                index = foundIndex + searchText.Length;

                if (index > line.Length)
                {
                    break;
                }
            }

            return count;
        }
    }
}