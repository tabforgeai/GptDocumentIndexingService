package docgpt.docindexing;

import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
// ... (ostali importi) ...
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import docgpt.docindexing.util.Util;


/**
 * markSeenAndGetPrevious vraća prethodni last_modified (ili -1), i uvek ažurira last_seen_scan za trenutni scan id.
 * cleanupNotSeen vraća batch obrisanih putanja tako da se mogu poslati u removeFileFromIndex() bez da se drži milion path-ova u memoriji.
 *
 * MODIFIKACIJA: Uklonjena je markSeenAndGetPrevious.
 * Pisanje se sada obavlja u jedinstvenom Writer Threadu pozivom metode doWriteTask(WriteTask task).
 * Čitanje (SELECT) je ostavljeno u thread-safe metodi getPreviousModified().
 *
 * @author svetozar.radojcin
 *
 */
public class SqliteFileStateStore implements AutoCloseable {
   private  Connection conn;

   private static final Logger log = LoggerFactory.getLogger(SqliteFileStateStore.class);

   // batch buffer
   private static final int BATCH_LIMIT = 500;//1000;
   private int pending = 0;
   private PreparedStatement psInsert;
   private PreparedStatement psUpdate;


   private static String SQL_INSERT = "INSERT INTO files(file_hash, file_path, last_modified, last_seen_scan) " +
            "VALUES (?, ?, ?, ?)";
   private static String SQL_UPDATE = "UPDATE files SET file_path=?, last_modified=?, last_seen_scan=? " +
            "WHERE file_hash=?";

   private static String busy_timeout = "?busy_timeout=60000";

   private Path dbPath;
   public SqliteFileStateStore(Path dbPath) throws SQLException {
      this.dbPath = dbPath;
      String url = "jdbc:sqlite:" + dbPath.toAbsolutePath().toString() + busy_timeout;

      this.conn = DriverManager.getConnection(url);

      // ⭐⭐⭐ NOVI REDOSLED: Postavi autocommit NA TRUE, izvrši PRAGMA, pa ga isključi! ⭐⭐⭐

      // 1. Postavi Autocommit na TRUE (ako već nije, da bi PRAGMA bila zasebna transakcija)
      this.conn.setAutoCommit(true);

      // 2. AKTIVACIJA WAL REŽIMA (mora se izvršiti u Autocommit modu)
      try (Statement stmt = this.conn.createStatement()) {
         stmt.execute("PRAGMA journal_mode=WAL;");
      }

      // 3. ISKLJUČI Autocommit za logiku aplikacije
      this.conn.setAutoCommit(false);

      // 4. Inicijalizacija šeme
      ensureSchema(); // OBAVEZNO nakon isključivanja autocommit-a

      // 5. Pripremi izraze
      psInsert = conn.prepareStatement(SQL_INSERT);
      psUpdate = conn.prepareStatement(SQL_UPDATE);
   }
   public int countAllRows() {
      String sql = "SELECT COUNT(*) FROM Files";
      int count = 0;
      try (PreparedStatement pstmt = conn.prepareStatement(sql);
               ResultSet rs = pstmt.executeQuery()) {

         if (rs.next()) {
            count = rs.getInt(1);
         }
      } catch (SQLException e) {
         e.printStackTrace();
      }
      return count;

   }

   /**
    * Iako je file_hash izveden iz file_path (file_hash je rezultat f-je pathHash() odavde koja kao param prima file_path ), oni služe
    * različitim ulogama:
    *
    * file_hash: PRIMARYKEY  Brzo indeksiranje, pretraga i jedinstvena identifikacija. Optimalan za ključ zbog fiksne, kraće dužine.
    * file_path:  čitljivost za korisnika/developera - jasno se zna koji je fajl u pitanju
    * @throws SQLException
    */
   private void ensureSchema() throws SQLException {
      try (Statement s = conn.createStatement()) {
         s.executeUpdate(
                  "CREATE TABLE IF NOT EXISTS files (" +
                           "file_hash TEXT PRIMARY KEY," +
                           "file_path TEXT," +
                           "last_modified INTEGER," +
                           "last_seen_scan INTEGER" +
                           ")"
                  );
         s.executeUpdate("CREATE INDEX IF NOT EXISTS idx_last_seen_scan ON files(last_seen_scan)");
         conn.commit();
      }
   }

   /** Compute a reasonably safe (and fast) hash string for path
    * Kao param prima aspolutnu putanju do fajla
    * Cak i da se sadzaj fajla promeni, a putanja ostane ista, ova f-ja ce vratiti istu vrednost u dva poziva
    * */
   public static String pathHash(String path) {
      //... (Implementacija ista)
      try {
         MessageDigest md = MessageDigest.getInstance("SHA-256"); // ili "SHA-256"
         byte[] digest = md.digest(path.getBytes());
         StringBuilder sb = new StringBuilder();
         for (byte b : digest) {
            sb.append(String.format("%02x", b));
         }
         return sb.toString();
      } catch (NoSuchAlgorithmException e) {
         throw new RuntimeException(e);
      }
   }

   /**
    * Ovu metodu Worker Thread-ovi iz DocumentIndexingService.java mogu pozivati direktno.
    * ČITANJE JE DOZVOLJENO U WAL MODU.
    *
    *  --- problem sa vidljivoscu podataka koje writerThread salje u Sqlite:
    * Prvi SELECT, to jest, prvi poziv ove metode od strane workera (u Fazi 1 - recimo processExistingFiles()) započinje transakciju.
      -Ta transakcija kreira "sliku" baze u trenutku pokretanja i drži je.
      -worker-i nikada ne pozivaju commit() ili rollback() jer su samo čitači.
      -writerThread komituje promene (ubacuje ih u WAL).
      - Worker-i prelaze u Fazu 2 (periodični NETWORK_DRIVE scan) i nastavljaju da koriste istu otvorenu transakciju (jer nikada nije završena).

    Rezultat: Transakcija je "zastarela" i worker-i vide samo stanje baze koje je postojalo kada je prvi SELECT pozvan u Fazi 1.
    Promene koje je writerThread komitovao ostaju nevidljive.

     Brzo i čisto Rešenje: Forsiranje COMMIT-a na Čitačima - workerima, TO JEST, UPRAVO OVDE

     DAKLE:
      Problem je bio u tome što je globalna konekcija za čitanje (SA KOJOM RADE WORKERI), budući da joj je autoCommit bio isključen, automatski pokrenula
      transakciju sa prvim SELECT upitom i držala je otvorenom (i zastarelom) tokom celog životnog veka skeniranja.
      commit() je jednostavno zatvorio tu staru transakciju, primoravajući sledeći SELECT da započne novu, ažuriranu transakciju.
    *
    * @param fileHash
    * @return
    * @throws SQLException
    */
   public long getPreviousModified(String fileHash) throws SQLException {
      // RESENJE za to sto workeri, iako je writerThread u prvom prolazu, recimo processExistingFiles() upisao podatke o fajlovima
      // u SQLite i sve komitovao, i dalje ne vide te promene
      try {
         if (!conn.getAutoCommit()) {
            conn.commit(); // Forsira kraj stare transakcije
         }
      } catch (SQLException e) {
         // Obraditi: ako commit ne uspe (npr. nema šta da se commituje), ignorisati
      }
      try (PreparedStatement select = conn.prepareStatement(
               "SELECT last_modified FROM files WHERE file_hash=?")) {
         select.setString(1, fileHash);
         try (ResultSet rs = select.executeQuery()) {
            if (rs.next()) {
               return rs.getLong(1);
            }
         }
      }
      return -1L;
   }

   /**
    * ⭐⭐⭐ NOVI METOD ZA PISANJE KOJI KORISTI SAMO Writer Thread ⭐⭐⭐
    * Preuzima zadatak iz reda, dodaje ga u batch i vraća prethodnu vrednost preko Future.
    * NAPOMENA: Potrebno je da Writer Thread prvo izvrši SELECT pre poziva ove metode
    * da bi znao da li je u pitanju INSERT ili UPDATE.
    * * U cilju izbegavanja duplog SELECT-a (Worker Select, Writer Select), Writer Thread će
    * sada raditi i SELECT. Rezultat (prevLastModified) se vraća Worker Thread-u preko Future.
    */
   public void doWriteTask(WriteTask task) throws SQLException {
      // ⭐⭐⭐ PRVO PROVERI DA LI JE POISON TASK ⭐⭐⭐
      if (task.equals(WriteTask.FLUSH_POISON)) {
         log.info("🔄 Writer Thread primio FLUSH_POISON - flush-ujem batch...");
         flushBatch();
         task.resultFuture.complete(-1L); // Kompletiraj future da ne bi blokirao
         return;
      }

      if (task.equals(WriteTask.SHUTDOWN_POISON)) {
         log.info("🔚 Writer Thread primio SHUTDOWN_POISON - flush-ujem i pripremam se za zatvaranje...");
         flushBatch(); // Final flush pre zatvaranja
         task.resultFuture.complete(-1L);
         return;
      }

      // ... postojeći kod za normalne taskove ostaje ISTI
      log.info("doWriteTask() call, task: {}", task);

      // Proveri postoje li red - SELECT mora da se uradi unutar Writer Threada
      long prevLastModified = -1L;
      try (PreparedStatement select = conn.prepareStatement(
               "SELECT last_modified FROM files WHERE file_hash=?")) {

         select.setString(1, task.fileHash);
         try (ResultSet rs = select.executeQuery()) {
            if (rs.next()) {
               prevLastModified = rs.getLong(1);
            }
         }
      }

      // AKCIJA: INSERT ili UPDATE
      if (prevLastModified != -1L) {
         log.info(" - batch update za {}", task.filePath);
         // pripremi UPDATE u batch
         psUpdate.setString(1, task.filePath);
         psUpdate.setLong(2, task.lastModified);
         psUpdate.setInt(3, task.scanId);
         psUpdate.setString(4, task.fileHash);
         psUpdate.addBatch();
      } else {
         log.info(" - batch insert za {}", task.filePath);
         // pripremi INSERT u batch
         psInsert.setString(1, task.fileHash);
         psInsert.setString(2, task.filePath);
         psInsert.setLong(3, task.lastModified);
         psInsert.setInt(4, task.scanId);
         psInsert.addBatch();
      }

      pending++;

      if (pending >= BATCH_LIMIT) {
         flushBatch();
      }

      // Obavesti Worker Thread o prethodnoj vrednosti
      log.info("doWriteTask() prevLastModified: {}", prevLastModified);
      task.resultFuture.complete(prevLastModified);
   }
   /**
    * ⭐⭐⭐ UKLONJENA JE ZASTARELA markSeenAndGetPrevious METODA ⭐⭐⭐
    */
   /*
   public long markSeenAndGetPrevious(String fileHash, String filePath, long lastModified, int scanId) throws SQLException {
      //... UKLONJENO
   }
    */

   public void flushBatch() throws SQLException {
      if (pending == 0) {
         return;
      }
      // ... (Ostala implementacija flushBatch() ostaje ista)
      boolean success = false;

      try {
         // Nema potrebe za proverom AutoCommit ovde - već je isključeno u konstruktoru

         psInsert.executeBatch();
         psUpdate.executeBatch();

         conn.commit(); // 👈 Transakcija se završava ovde
         success = true;
         log.info("Uspesan flushBatch() commit!");
      } catch (SQLException e) {
         log.error("❌ SQLite batch commit failed: {}", Util.getStackTraceStr(e));

         try {
            // Rollback transakcije — osiguravamo da nema zaglavljenih promena
            // NE TREBA provera if (!conn.getAutoCommit()) jer znamo da je isključeno
            conn.rollback(); // 👈 Transakcija se završava ovde (neuspešno)
         } catch (SQLException rbEx) {
            log.error("⚠️ Rollback failed: {}", Util.getStackTraceStr(rbEx));
         }

         try {
            // Očisti batch da ne bi bio korumpiran/ponovo izvršen
            psInsert.clearBatch();
            psUpdate.clearBatch();
         } catch (SQLException ignore) { /* Ignorisati greške pri čišćenju */ }

         // KLJUČNO: Ovde bacamo izuzetak, a Writer Thread ga hvata i obaveštava Worker Thread preko Future!
         throw e;

      } finally {
         pending = 0;

         // Očisti batch uvek — to je siguran način
         try {
            psInsert.clearBatch();
            psUpdate.clearBatch();
         } catch (SQLException ignore) { /* Ignorisati greške pri čišćenju */ }

         // 🔹 Ako neuspeh, proverimo samo da li je konekcija zatvorena
         // Ponovno postavljanje AutoCommit moda je redundantno i rizično!
         if (!success) {
            try {
               if (conn.isClosed()) {
                  log.warn("⚠️ SQLite connection was closed after failure, reopening...");
                  reconnect();
               }
               // Ne radimo ništa ako nije zatvorena, sledeći executeBatch() bi trebalo
               // automatski da započne novu transakciju jer je AutoCommit=false.
            } catch (SQLException ignore) { }
         }
      }
   }
   private void reconnect() {
      // ... (Implementacija reconnect ostaje ista)
      try {
         this.conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath.toAbsolutePath() + busy_timeout);

         // 1. Privremeno Autocommit TRUE
         this.conn.setAutoCommit(true);

         // 2. AKTIVACIJA WAL REŽIMA
         try (Statement stmt = this.conn.createStatement()) {
            stmt.execute("PRAGMA journal_mode=WAL;");
         }

         // 3. Postavi Autocommit na FALSE za dalji rad
         this.conn.setAutoCommit(false);

         this.psInsert = conn.prepareStatement(SQL_INSERT);
         this.psUpdate = conn.prepareStatement(SQL_UPDATE);
         log.info("🔁 Reconnected to SQLite, WAL enabled");
      } catch (SQLException e) {
         throw new RuntimeException("Failed to reconnect to SQLite", e);
      }
   }


   /**
    * Cleanup: find rows whose last_seen_scan != scanId, return list of file_paths for deletion handling.
    * Note: delete happens in batches to avoid giant transactions.
    */
   public List<String> cleanupNotSeen(int scanId, int batchLimit) throws SQLException {
      // ... (Implementacija cleanupNotSeen ostaje ista)
      List<String> deletedPaths = new ArrayList<>();
      String selectSql = "SELECT file_hash, file_path FROM files WHERE last_seen_scan != ? LIMIT ?";
      try (PreparedStatement ps = conn.prepareStatement(selectSql)) {
         ps.setInt(1, scanId);
         ps.setInt(2, batchLimit);
         try (ResultSet rs = ps.executeQuery()) {
            List<String> hashesToDelete = new ArrayList<>();
            while (rs.next()) {
               hashesToDelete.add(rs.getString(1));
               deletedPaths.add(rs.getString(2));
            }
            if (!hashesToDelete.isEmpty()) {
               // delete them
               StringBuilder inClause = new StringBuilder();
               inClause.append("(");
               for (int i = 0; i < hashesToDelete.size(); i++) {
                  inClause.append("?");
                  if ((i + 1) < hashesToDelete.size()) {
                     inClause.append(",");
                  }
               }
               inClause.append(")");
               String delSql = "DELETE FROM files WHERE file_hash IN " + inClause.toString();
               try (PreparedStatement dps = conn.prepareStatement(delSql)) {
                  for (int i = 0; i < hashesToDelete.size(); i++) {
                     dps.setString(i + 1, hashesToDelete.get(i));
                  }
                  dps.executeUpdate();
               }
               conn.commit();
            }
         }
      }
      conn.commit();
      return deletedPaths;
   }

   @Override
   public void close() throws SQLException {
      flushBatch(); // commit everything pending
      if (psInsert != null) {
         psInsert.close();
      }
      if (psUpdate != null) {
         psUpdate.close();
      }
      conn.close();
   }

}