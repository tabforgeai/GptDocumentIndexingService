package docgpt.docindexing;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class SyntheticFileGenerator {

   public static void main(String[] args) throws Exception {
      Path root = Paths.get("d:/stress_test_data");
      int numFolders = 1000;    // broj foldera
      int filesPerFolder = 1000; // broj fajlova po folderu

      generateSyntheticData(root, numFolders, filesPerFolder);
   }

   public static void generateSyntheticData(Path root, int numFolders, int filesPerFolder) throws IOException, InterruptedException {
      Files.createDirectories(root);
      ExecutorService pool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
      AtomicInteger counter = new AtomicInteger(0);

      for (int f = 0; f < numFolders; f++) {
         Path folder = root.resolve("folder_" + f);
         Files.createDirectories(folder);

         pool.submit(() -> {
            for (int i = 0; i < filesPerFolder; i++) {
               try {
                  Path file = folder.resolve("file_" + i + ".txt");
                  String content = "Synthetic test data " + counter.incrementAndGet() + "\n";
                  Files.write(file, content.getBytes());
               } catch (IOException e) {
                  System.err.println("⚠️ Greška pri kreiranju fajla: " + e.getMessage());
               }
            }
         });
      }

      pool.shutdown();
      pool.awaitTermination(1, TimeUnit.HOURS);
      System.out.println("✅ Generisano " + counter.get() + " fajlova u " + numFolders + " foldera.");
   }
}
