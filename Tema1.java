import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;

public class Tema1 {
    private static final String OUTPUT_DIR = ".";

    public static void main(String[] args) throws IOException, InterruptedException {
        // --- 1. SETUP & CITIRE ARGUMENTE ---
        if (args.length < 3) {
            System.err.println("Usage: java Tema1 <threads> <articles_file> <inputs_file>");
            return;
        }

        int numThreads = Integer.parseInt(args[0]);
        String articlesFilePath = args[1];
        String inputsFilePath = args[2];

        // Citire cai articole
        File articlesFileObj = new File(articlesFilePath);
        String baseDir;
        if (articlesFileObj.getParent() != null) {
            baseDir = articlesFileObj.getParent();
        } else {
            baseDir = ".";
        }

        List<String> jsonFiles = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new FileReader(articlesFileObj))) {
            br.readLine(); // skip count
            String line;
            while ((line = br.readLine()) != null) {
                // Trim la calea fisierului este safe si necesar
                File fullPath = new File(baseDir, line.trim());
                jsonFiles.add(fullPath.getAbsolutePath());
            }
        }

        // Citire cai inputs
        File inputsFile = new File(inputsFilePath);
        String baseDirInputs;
        if (inputsFile.getParent() != null) {
            baseDirInputs = inputsFile.getParent();
        } else {
            baseDirInputs = ".";
        }

        String languagePath = null;
        String categoriesPath = null;
        String stopWordsPath = null;

        try (BufferedReader br = new BufferedReader(new FileReader(inputsFile))) {
            br.readLine(); // skip number of files
            languagePath = new File(baseDirInputs, br.readLine().trim()).getAbsolutePath();
            categoriesPath = new File(baseDirInputs, br.readLine().trim()).getAbsolutePath();
            stopWordsPath = new File(baseDirInputs, br.readLine().trim()).getAbsolutePath();
        }

        List<String> validLanguages = readAuxiliaryFile(languagePath);
        List<String> validCategories = readAuxiliaryFile(categoriesPath);
        List<String> stopWords = readAuxiliaryFile(stopWordsPath);

        // --- 2. INITIALIZARE STRUCTURI DATE ---
        List<Article> allArticles = Collections.synchronizedList(new ArrayList<>());
        List<Article> uniqueArticles = Collections.synchronizedList(new ArrayList<>());

        ConcurrentHashMap<String, Integer> uuidCounts = new ConcurrentHashMap<>();
        ConcurrentHashMap<String, Integer> titleCounts = new ConcurrentHashMap<>();

        ConcurrentHashMap<String, Set<String>> articlesByLanguage = new ConcurrentHashMap<>();
        ConcurrentHashMap<String, Set<String>> articlesByCategory = new ConcurrentHashMap<>();

        ConcurrentHashMap<String, Integer> keyWordCount = new ConcurrentHashMap<>();
        ConcurrentHashMap<String, Integer> authorCounts = new ConcurrentHashMap<>();

        CyclicBarrier barrier = new CyclicBarrier(numThreads);
        Thread[] threads = new Thread[numThreads];

        // --- 3. PORNIRE WORKERS ---
        for (int i = 0; i < numThreads; i++) {
            threads[i] = new Worker(i, numThreads, jsonFiles, allArticles, uniqueArticles,
                    barrier, uuidCounts, titleCounts,
                    validLanguages, validCategories,
                    articlesByLanguage, articlesByCategory,
                    stopWords, keyWordCount, authorCounts);
            threads[i].start();
        }

        for (Thread t : threads) {
            t.join();
        }




    }
    private static List<String> readAuxiliaryFile(String path) throws IOException {
        List<String> result = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new FileReader(path))) {
            br.readLine(); // Skip prima linie (numarul)
            String line;
            while ((line = br.readLine()) != null) {
                result.add(line.trim());
            }
        }
        return result;
    }
}