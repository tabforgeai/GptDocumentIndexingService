package docgpt.docindexing;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Poruka za SQLite Writer Thread.
 * Sadrži podatke za upis i CompletableFuture za asinhroni povratak rezultata Worker Thread-u.
 */
public class WriteTask {
   public final String fileHash;
   public final String filePath;
   public final long lastModified;
   public final int scanId;
   public final CompletableFuture<Long> resultFuture;

   // ⭐⭐⭐ DVA RAZLIČITA POISON TIPA ⭐⭐⭐
   public static final WriteTask SHUTDOWN_POISON = new WriteTask("SHUTDOWN", "", -1, -1);
   public static final WriteTask FLUSH_POISON = new WriteTask("FLUSH", "", -1, -1);

   public WriteTask(String fileHash, String filePath, long lastModified, int scanId) {
      this.fileHash = fileHash;
      this.filePath = filePath;
      this.lastModified = lastModified;
      this.scanId = scanId;
      this.resultFuture = new CompletableFuture<>();
   }

   // Konstruktor za poison taskove
   private WriteTask(String fileHash, String filePath, long lastModified, int scanId, CompletableFuture<Long> future) {
      this.fileHash = fileHash;
      this.filePath = filePath;
      this.lastModified = lastModified;
      this.scanId = scanId;
      this.resultFuture = future;
   }

   @Override
   public String toString() {
      if (this == SHUTDOWN_POISON) {
         return "WriteTask(SHUTDOWN_POISON)";
      }
      if (this == FLUSH_POISON) {
         return "WriteTask(FLUSH_POISON)";
      }
      return String.format("WriteTask{hash=%s, path=%s, modified=%d, scan=%d}",
               fileHash, filePath, lastModified, scanId);
   }

   // ⭐⭐⭐ BITNO: Override equals za poison pill provere ⭐⭐⭐
   @Override
   public boolean equals(Object obj) {
      if (this == obj) {
         return true;
      }
      if ((obj == null) || (getClass() != obj.getClass())) {
         return false;
      }
      WriteTask that = (WriteTask) obj;

      // Provera da li su oba poison pill-ovi
      if ((this == SHUTDOWN_POISON) && (that == SHUTDOWN_POISON)) {
         return true;
      }
      if ((this == FLUSH_POISON) && (that == FLUSH_POISON)) {
         return true;
      }

      // Normalna provera za regular taskove
      return fileHash.equals(that.fileHash) &&
               filePath.equals(that.filePath) &&
               (lastModified == that.lastModified) &&
               (scanId == that.scanId);
   }

   @Override
   public int hashCode() {
      return Objects.hash(fileHash, filePath, lastModified, scanId);
   }
}