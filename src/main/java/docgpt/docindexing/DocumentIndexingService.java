package docgpt.docindexing;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import docgpt.docindexing.parser.DocumentParseException;
import docgpt.docindexing.parser.DocumentParser;
import docgpt.docindexing.parser.DocumentParserFactory;
import docgpt.docindexing.processor.DocumentProcessor;
import docgpt.docindexing.util.Util;
import io.milvus.client.MilvusClient;
import io.milvus.client.MilvusServiceClient;
import io.milvus.grpc.DataType;
import io.milvus.grpc.GetVersionResponse;
import io.milvus.grpc.MutationResult;
import io.milvus.param.ConnectParam;
import io.milvus.param.IndexType;
import io.milvus.param.MetricType;
import io.milvus.param.R;
import io.milvus.param.RpcStatus;
import io.milvus.param.collection.CreateCollectionParam;
import io.milvus.param.collection.FieldType;
import io.milvus.param.collection.HasCollectionParam;
import io.milvus.param.collection.LoadCollectionParam;
import io.milvus.param.collection.ReleaseCollectionParam;
import io.milvus.param.dml.DeleteParam;
import io.milvus.param.index.CreateIndexParam;


/**
 *  Šta se dešava kada pokreneš aplikaciju:

    Prvo pokretanje: Kreiraće se config/config.properties pored JAR fajla sa podrazumevanim vrednostima, ako tamo tog fajla vec nema


    Production: Korisnik može da menja config.properties bez reinstallacije

    ---build komande:

  zahteva da se instalira
  d:\Install\WiX Toolset\
  vidi read_me.txt tamo.


    Maven koristi jpackage iz Jave koja je setovana u mvn.cmd, u mom slucaju:
    JAVA_HOME=c:\Java_18\


  Kako pokrenuti build

  - Windows EXE:
  cd c:\MyWorkspace\GptDocumentIndexingService\
  d:\Maven\bin\mvn clean package -P windows-exe

  Ovo ce napraviti fajl
  c:\MyWorkspace\GptDocumentIndexingService\target\jpackage\DocGPT-Indexing-1.0.0.exe

  To je install fajl.
  kada se aplikacija instalira na Win, pre pokretanja treba podesiti
  <install_dir>/app/config/config.properties

  pa zatim pokrenuti app

  Log fajl aplikacije  na lokaciji:
  <install_dir>/logs/gpt-indexing.log


  - Linux DEB: na Ubunu sistemu:
  mvn clean package -P linux-deb

  za detalje Linux DEB, vidi:
     c:\MyWorkspace\DokumentaGPT-Installer\indexing-service-linux-deb\Dockerfile



          ----------------------
  Standardno ponašanje jpackage EXE aplikacije

Kada pokreneš .exe, launcher startuje JVM u pozadini i pokreće tvoju glavnu klasu.

Ako tvoja aplikacija nema GUI (kao što je server ili “watch folder” proces), neće biti prozor ili tray ikona — deluje “nevidljivo”.

EXE sam po sebi ne otvara konzolu ako nisi podesio --console opciju.

---Uslov da se moze konektovani Milvus koji radi na mojoj masini:---
  Treba da propustiš dolazni saobraćaj na tom portu (19530) u Windows Firewallu na tvom računaru:
    -Pokreni PowerShell:
    U Windows 11 pritisni Start, ukucaj
    powershell

    Desni klik → Run as administrator (moraš imati admin prava da menjaš firewall).


    New-NetFirewallRule -DisplayName "Allow TCP 19530" -Direction Inbound -Protocol TCP -LocalPort 19530 -Action Allow

   -Ukidanje dolaznog saobracaja iz PowerShell:
     Remove-NetFirewallRule -DisplayName "Allow TCP 19530"

   Propustanje dolazni i odlazni saobracaj kroz port 7000 (za Search service):
       -Dozvoli dolazni (Inbound) saobraćaj na portu 7000:
         New-NetFirewallRule -DisplayName "Allow TCP 7000 Inbound" -Direction Inbound -Protocol TCP -LocalPort 7000 -Action Allow

       -Dozvoli odlazni (Outbound) saobraćaj na portu 7000:
          New-NetFirewallRule -DisplayName "Allow TCP 7000 Outbound" -Direction Outbound -Protocol TCP -LocalPort 7000 -Action Allow

   - Ako želiš kasnije da ih obrišeš:
     Remove-NetFirewallRule -DisplayName "Allow TCP 7000 Inbound"
     Remove-NetFirewallRule -DisplayName "Allow TCP 7000 Outbound"


     u config.properties, druga masina za
     milvus.host
     postavi IP moje masine:
       192.168.67.137
   -------------------
   Sada imamo 3 glavne metode:

    startPollingForNetworkDrive() - entry point

    initialScanOptimized() - inicijalno skeniranje

    performPollingScanFullyOptimized() - periodično skeniranje

    processFileImmediately() - obrada pojedinačnog fajla

    ---POKRETANJE--------

    -Xms2g -Xmx6g -XX:+UseG1GC -XX:MaxGCPauseMillis=200





 *
 */
public class DocumentIndexingService {

   private final DocumentParserFactory parserFactory;
   private DocumentProcessor documentProcessor;

   public DocumentIndexingService() {
      this.parserFactory = new DocumentParserFactory();
      log.info("Supported extensions: {}", parserFactory.getSupportedExtensions());
   }

   private static final Logger log = LoggerFactory.getLogger(DocumentIndexingService.class);

   // Mapa za praćenje zakazanih task-ova
   private final Map<Path, ScheduledFuture<?>> scheduledTasks = new ConcurrentHashMap<>();

   // Executor za obradu fajlova
   private final ScheduledExecutorService fileProcessor = Executors.newScheduledThreadPool(2);

   // RecursiveDirectoryWatcher
   private RecursiveDirectoryWatcher directoryWatcher;

   private MilvusClient milvusClient;

   // ⭐⭐⭐ POBOLJŠANA KONFIGURACIJA ⭐⭐⭐
   private String milvusHost;
   private int milvusPort;
   private String collectionName;
   private String rootFolder;
   private boolean processExistingFiles;
   private StorageType storageType;
   private int networkPollInterval;

   // Konfiguracione konstante
   private static final String CONFIG_FILE = "config.properties";
   private static final String DEFAULT_MILVUS_HOST = "localhost";
   private static final int DEFAULT_MILVUS_PORT = 19530;
   private static final String DEFAULT_COLLECTION_NAME = "document_chunks";
   private static final String DEFAULT_ROOT_FOLDER = System.getProperty("user.home") + "/docgpt/documents";
   private static final boolean DEFAULT_PROCESS_EXISTING = true;
   private static final StorageType DEFAULT_STORAGE_TYPE = StorageType.LOCAL_DRIVE;
   private static final int DEFAULT_NETWORK_POLL_INTERVAL = 30000; // 30 sekundi

   public enum StorageType {
      LOCAL_DRIVE,
      NETWORK_DRIVE
   }

   // ⭐⭐⭐ NOVE KOMPONENTE ZA SINGLE WRITER MODEL ⭐⭐⭐
   private SqliteFileStateStore stateStore; // Globalna instanca za CLEANUP i Čitanje (SELECT)
   private SqliteFileStateStore writerStateStore; // INSTANCA SAMO ZA PISANJE
   private BlockingQueue<WriteTask> writeQueue; // Red za komunikaciju
   private Thread writerThread; // Posvećeni Writer Thread
   // ⭐⭐⭐ END: NOVE KOMPONENTE ⭐⭐⭐

   private Path dbFile;
   private Path stateDbPath; // npr. rootFolder/.docgpt_state/index_state.db
   private static final int CLEANUP_BATCH = 1000; // koliko obrisanih path-ova procesirati po jednom cleanup pozivu

   /**
    * ⭐⭐⭐ POBOLJŠAN MAIN METOD SA KONFIGURACIJOM ⭐⭐⭐
    */
   public static void main(String[] args) {
      log.info("Starting Document Indexing Service (Standalone)...");
      Runtime runtime = Runtime.getRuntime();
      log.info("=== JVM PARAMETERS ===");
      log.info("Max Memory: " + (runtime.maxMemory() / (1024 * 1024)) + "MB");
      log.info("Total Memory: " + (runtime.totalMemory() / (1024 * 1024)) + "MB");

      // FORCE IPv4
      System.setProperty("java.net.preferIPv4Stack", "true");

      DocumentIndexingService service = new DocumentIndexingService();

      try {
         // Učitaj konfiguraciju
         service.loadConfiguration();

         // Prikaži konfiguraciju
         service.printConfiguration();

         // ⭐⭐⭐ DODAJ SHUTDOWN HOOK PRE SVEGA ⭐⭐⭐
         Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown hook activated...");
            service.shutdown();
         }));

         // Inicijalizuj Milvus
         service.initialize();
         // ✅ INIT SQLITE STORE
         Path rootPath = Paths.get(service.rootFolder);
         try {
            service.stateDbPath = rootPath.resolve(".docgpt_state");
            Files.createDirectories(service.stateDbPath);

            Path dbFile = service.stateDbPath.resolve("index_state.db");
            service.dbFile = dbFile;

            // ⭐⭐⭐ KREIRANJE STATE STORE-OVA I QUEUE-A ⭐⭐⭐
            service.writerStateStore = new SqliteFileStateStore(dbFile); // Instance za pisanje
            service.stateStore = new SqliteFileStateStore(dbFile); // Instance za čitanje (Worker threadovi će je koristiti)
            service.writeQueue = new ArrayBlockingQueue<>(50000); // Veći red za pisanje, citace ga writer thread koji se pokrece odmah ispod
            // puni se u processExistingFiles() i u performPollingScanFullyOptimizedParallel() za podacima za SQLite
            service.startWriterThread(); // Pokreni posvećeni Writer Thread. Cita writeQueue u koga WriteTask-ove upisuju workeri u processExistingFiles() i u mreznom skeniranju
            // ⭐⭐⭐ END: KREIRANJE STATE STORE-OVA I QUEUE-A ⭐⭐⭐


            log.info("Using SQLite DB file: {}", dbFile.toAbsolutePath());
            int count = service.stateStore.countAllRows();
            log.info("Database contains {} records before scanning", count);

         } catch (Exception e) {
            log.error("Cannot initialize state (SQLite)", Util.getStackTraceStr(e));
            throw new RuntimeException(e);
         }


         // Obradi postojeće fajlove ako je podešeno
         if (service.processExistingFiles) {
            //service.removeDataFromMilvusCollection();
            service.processExistingFiles(rootPath);
         }

         // Pokreni monitoring u zavisnosti od tipa storage-a
         service.startMonitoring();

         log.info("Service started successfully. Main thread waiting...");

         // ⭐⭐⭐ KLJUČNA PROMENA: Main thread ostaje živ ⭐⭐⭐
         keepMainThreadAlive();

      } catch (Exception e) {
         log.error("Critical error starting service", Util.getStackTraceStr(e));
         System.exit(1);
      }
   }

   /**
    * ⭐⭐⭐ NOVI METOD: POKREĆE POSVEĆENI SQLITE WRITER THREAD ⭐⭐⭐
    * Cita writeQueue u koga WriteTask-ove upisuju
    */
   /**
    * ⭐⭐⭐ MODIFIKOVANO: Writer Thread radi KONTINUIRANO tokom celog životnog veka aplikacije ⭐⭐⭐
    */
   private void startWriterThread() {
      this.writerThread = new Thread(() -> {
         try {
            log.info("SQLite Writer Thread started (continuous mode)...");
            while (true) {
               // Čeka zadatak za pisanje iz reda
               WriteTask task = writeQueue.take();
               log.debug("Writer thread received task: {}", task);

               // ⭐⭐⭐ PROVERA POISON TIPOVA ⭐⭐⭐
               if (task.equals(WriteTask.SHUTDOWN_POISON)) {
                  log.info("Writer Thread received SHUTDOWN_POISON - shutting down...");
                  break;
               }

               if (task.equals(WriteTask.FLUSH_POISON)) {
                  log.info("Writer Thread received flush signal - flushing batch...");
                  try {
                     writerStateStore.flushBatch();
                     log.info("Batch flushed successfully");
                     task.resultFuture.complete(0L);
                  } catch (SQLException e) {
                     log.error("Error flushing batch: {}", Util.getStackTraceStr(e));
                     task.resultFuture.completeExceptionally(e);
                  }
                  continue;
               }

               // ⭐⭐⭐ NORMALAN RAD: Obrada regularnih taskova ⭐⭐⭐
               try {
                  writerStateStore.doWriteTask(task);
               } catch (SQLException e) {
                  log.error("Error writing to SQLite (Writer Thread): {}", Util.getStackTraceStr(e));
                  // Ako upis ne uspe, obavesti Worker
                  if (task.resultFuture != null) {
                     task.resultFuture.completeExceptionally(e);
                  }
               }
            }
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("SQLite Writer Thread interrupted");
         } finally {
            // Po izlasku (nakon SHUTDOWN_POISON-a), flush-ovati i zatvoriti konekciju
            try {
               writerStateStore.close();
               log.info("SQLite Writer Thread finished and connection closed.");
            } catch (SQLException e) {
               log.error("Error closing writer DB connection", e);
            }
         }
      }, "Sqlite-Writer-Thread");

      this.writerThread.start();
   }

   /**
    * ⭐⭐⭐ MODIFIKOVANO: SAMO EKSTERNA KONFIGURACIJA ⭐⭐⭐
    */
   private void loadConfiguration() {
      // ... (Implementacija loadConfiguration ostaje ista)
      Properties config = new Properties();

      // ⭐⭐⭐ SAMO EKSTERNA KONFIGURACIJA - NEMA EMBEDDED ⭐⭐⭐
      Path externalConfigPath = getExternalConfigPath();

      try {
         if (Files.exists(externalConfigPath)) {
            try (InputStream input = Files.newInputStream(externalConfigPath)) {
               config.load(input);
               log.info("Configuration loaded from: {}", externalConfigPath);
            }
         } else {
            // ⭐⭐⭐ KREIRAJ DEFAULT CONFIG AKO NE POSTOJI ⭐⭐⭐
            createDefaultConfig(externalConfigPath);
            try (InputStream input = Files.newInputStream(externalConfigPath)) {
               config.load(input);
               log.info("Default configuration created and loaded: {}", externalConfigPath);
            }
         }
      } catch (IOException e) {
         log.warn("Cannot load configuration, using defaults", e);
      }

      // ⭐⭐⭐ HIERARHIJA KONFIGURACIJE ⭐⭐⭐
      // 1. Environment varijable (najviši prioritet)
      // 2. Config fajl
      // 3. Podrazumevane vrednosti

      this.milvusHost = getConfigValue(
               "DOCGPT_MILVUS_HOST",           // ENV varijabla
               config.getProperty("milvus.host"), // Config fajl
               DEFAULT_MILVUS_HOST             // Podrazumevano
               );

      this.milvusPort = Integer.parseInt(getConfigValue(
               "DOCGPT_MILVUS_PORT",
               config.getProperty("milvus.port"),
               String.valueOf(DEFAULT_MILVUS_PORT)
               ));

      this.collectionName = getConfigValue(
               "DOCGPT_COLLECTION_NAME",
               config.getProperty("collection.name"),
               DEFAULT_COLLECTION_NAME
               );

      this.rootFolder = getConfigValue(
               "DOCGPT_ROOT_FOLDER",
               config.getProperty("indexing.root.folder"),
               DEFAULT_ROOT_FOLDER
               );

      this.processExistingFiles = Boolean.parseBoolean(getConfigValue(
               "DOCGPT_PROCESS_EXISTING",
               config.getProperty("indexing.process.existing"),
               String.valueOf(DEFAULT_PROCESS_EXISTING)
               ));

      // Storage type konfiguracija
      String storageTypeStr = getConfigValue(
               "DOCGPT_STORAGE_TYPE",
               config.getProperty("indexing.storage.type"),
               DEFAULT_STORAGE_TYPE.name()
               );

      try {
         this.storageType = StorageType.valueOf(storageTypeStr.toUpperCase());
      } catch (IllegalArgumentException e) {
         log.warn("Unknown storage type: {}, using LOCAL_DRIVE", storageTypeStr);
         this.storageType = DEFAULT_STORAGE_TYPE;
      }

      this.networkPollInterval = Integer.parseInt(getConfigValue(
               "DOCGPT_NETWORK_POLL_INTERVAL",
               config.getProperty("indexing.network.poll.interval"),
               String.valueOf(DEFAULT_NETWORK_POLL_INTERVAL)
               ));
   }

   /**
    * ⭐⭐⭐ NOVA METODA: KREIRAJ DEFAULT CONFIG FAJL ⭐⭐⭐
    */
   private void createDefaultConfig(Path configPath) throws IOException {
      // Kreiraj parent directory ako ne postoji
      Files.createDirectories(configPath.getParent());

      // ⭐⭐⭐ ISPRAVLJENO: Koristi standardne stringove umesto text blocks ⭐⭐⭐
      String defaultConfig =
               "# Document Indexing Service Configuration\n" +
                        "# OVAJ FAJL MOŽETE MENJATI BEZ REINSTALACIJE\n" +
                        "# Restartujte servis nakon promene konfiguracije\n" +
                        "\n" +
                        "# Milvus Connection - podešavanje za remote Milvus\n" +
                        "milvus.host=localhost\n" +
                        "milvus.port=19530\n" +
                        "collection.name=document_chunks\n" +
                        "\n" +
                        "# Indexing Configuration\n" +
                        "indexing.root.folder=C:/dmsdata\n" +
                        "indexing.process.existing=true\n" +
                        "indexing.storage.type=LOCAL_DRIVE\n" +
                        "\n" +
                        "# Network Drive Settings (koristite NETWORK_DRIVE za mrežne diskove)\n" +
                        "indexing.network.poll.interval=30000\n";

      Files.writeString(configPath, defaultConfig);
      log.info("Default config file created: {}", configPath);
   }

   /**
    * ⭐⭐⭐ POMOĆNA METODA ZA KONFIGURACIJU ⭐⭐⭐
    */
   private String getConfigValue(String envVar, String configValue, String defaultValue) {
      // Prvo proveri environment varijablu
      String envValue = System.getenv(envVar);
      if ((envValue != null) && !envValue.trim().isEmpty()) {
         log.debug("Using {} from environment variable: {}", envVar, envValue);
         return envValue.trim();
      }

      // Zatim proveri config fajl
      if ((configValue != null) && !configValue.trim().isEmpty()) {
         log.debug("Using {} from config file: {}", envVar, configValue);
         return configValue.trim();
      }

      // Na kraju podrazumevanu vrednost
      log.debug("Using default value for {}: {}", envVar, defaultValue);
      return defaultValue;
   }

   private Path getExternalConfigPath() {
      // Location 1: /etc/docgpt/ — Linux system config
      Path etcConfig = Paths.get("/etc/docgpt", CONFIG_FILE);
      if (Files.exists(etcConfig)) {
         log.info("Found config in /etc/docgpt: {}", etcConfig.toAbsolutePath());
         return etcConfig;
      }

      // Location 2: same folder as the JAR — jpackage install (Windows: <install>/app/, Linux: <install>/lib/app/)
      Path jarDirConfig = resolveJarDirConfig();
      if (jarDirConfig != null && Files.exists(jarDirConfig)) {
         log.info("Found config next to JAR: {}", jarDirConfig.toAbsolutePath());
         return jarDirConfig;
      }

      // Location 3: config/ subfolder of working directory — development mode
      Path devConfig = Paths.get("config", CONFIG_FILE);
      if (Files.exists(devConfig)) {
         log.info("Found config in config/ folder: {}", devConfig.toAbsolutePath());
         return devConfig;
      }

      // Location 4: current working directory
      Path cwdConfig = Paths.get(CONFIG_FILE);
      if (Files.exists(cwdConfig)) {
         log.info("Found config in working directory: {}", cwdConfig.toAbsolutePath());
         return cwdConfig;
      }

      // Default: create next to JAR if possible, otherwise in config/ subfolder
      if (jarDirConfig != null) {
         return jarDirConfig;
      }
      return devConfig;
   }

   private Path resolveJarDirConfig() {
      try {
         Path jarPath = Paths.get(
            DocumentIndexingService.class.getProtectionDomain().getCodeSource().getLocation().toURI()
         );
         return jarPath.getParent().resolve(CONFIG_FILE);
      } catch (Exception e) {
         log.debug("Could not resolve JAR directory for config lookup: {}", e.getMessage());
         return null;
      }
   }

   /**
    * ⭐⭐⭐ PRIKAZ KONFIGURACIJE ⭐⭐⭐
    */
   private void printConfiguration() {
      // ... (Implementacija printConfiguration ostaje ista)
      log.info("=== DOCUMENT INDEXING SERVICE CONFIGURATION ===");
      log.info("Milvus: {}:{}", milvusHost, milvusPort);
      log.info("Collection: {}", collectionName);
      log.info("Root folder: {}", rootFolder);
      log.info("Process existing files: {}", processExistingFiles);
      log.info("Storage type: {}", storageType);
      if (storageType == StorageType.NETWORK_DRIVE) {
         log.info("Network poll interval: {}ms", networkPollInterval);
      }
      log.info("=============================================");
   }

   /**
    * ⭐⭐⭐ POKRETANJE MONITORINGA PREMA TIPU STORAGE-A ⭐⭐⭐
    */
   private void startMonitoring() {
      // ... (Implementacija startMonitoring ostaje ista)
      Path rootPath = Paths.get(rootFolder);

      // Proveri i kreiraj folder ako ne postoji
      if (!Files.exists(rootPath) || !Files.isDirectory(rootPath)) {
         log.error("Path does not exist or is not a directory: {}", rootPath);
         try {
            Files.createDirectories(rootPath);
            log.info("Created documents folder: {}", rootPath);
         } catch (IOException e) {
            log.error("Cannot create documents folder: {}", rootPath, e);
            throw new RuntimeException("Ne mogu da kreiram documents folder", e);
         }
      }

      switch (storageType) {
      case LOCAL_DRIVE:
         log.info("Starting WatchService for LOCAL_DRIVE...");
         startWatchingInBackground(rootPath);
         break;

      case NETWORK_DRIVE:
         log.info("Starting Polling for NETWORK_DRIVE (interval: {}ms)...", networkPollInterval);
         startPollingForNetworkDrive(rootPath);
         break;

      default:
         throw new IllegalStateException("Nepodržan storage type: " + storageType);
      }
   }

   /**
    * Pokreće RecursiveDirectoryWatcher u background thread-u - GLAVNA PROMENA
    */
   public void startWatchingInBackground(Path rootFolder) {
      // ... (Implementacija startWatchingInBackground ostaje ista)
      try {
         log.info("Starting RecursiveDirectoryWatcher for: {}", rootFolder);

         // Kreiraj watcher sa parametrima: checkInterval=500ms, stableCount=3
         directoryWatcher = new RecursiveDirectoryWatcher(rootFolder, 500, 3) {
            @Override
            protected void onFileCreatedOrModified(Path path) {
               log.info("File stable: {}", path);
               removeFileFromIndex(path);
               processSingleFile(path, "CREATED/MODIFIED");
            }

            @Override
            protected void onFileDeleted(Path path) {
               log.info("File deleted: {}", path);
               removeFileFromIndex(path);
            }

            @Override
            protected void onDirectoryCreated(Path path) {
               log.info("Directory created: {}", path);
               // Automatski će biti registrovan od strane watcher-a
            }

            @Override
            protected void onDirectoryDeleted(Path path) {
               log.info("Directory deleted: {}", path);
               removeDirectoryFromIndex(path);
            }

            @Override
            protected void onError(String message, Exception e) {
               log.error("Error in watcher: {}", message, Util.getStackTraceStr(e));
            }
         };

         // Pokreni watcher
         directoryWatcher.start();
         log.info("RecursiveDirectoryWatcher started successfully");

      } catch (IOException e) {
         log.error("Error starting RecursiveDirectoryWatcher", Util.getStackTraceStr(e));
         throw new RuntimeException("Ne mogu da pokrenem file watcher", e);
      }
   }


   /**
    * PROVERI DA LI SE KREIRA
    * docgpt_state/index_state.db
    * @param rootFolder
    */
   private void startPollingForNetworkDrive(Path rootFolder) {
      // ... (Implementacija startPollingForNetworkDrive ostaje ista)
      log.info("Starting polling mechanism for NETWORK_DRIVE...");


      // schedule periodic scan
      ScheduledFuture<?> pollingTask = fileProcessor.scheduleAtFixedRate(
               () -> {
                  try {
                     //performPollingScanFullyOptimized(rootFolder);
                     performPollingScanFullyOptimizedParallel(rootFolder);
                  } catch (Exception e) {
                     log.error("Error during polling scan: {}", e.getMessage(), Util.getStackTraceStr(e));
                  }
               },
               0,
               networkPollInterval,
               TimeUnit.MILLISECONDS
               );

      scheduledTasks.put(rootFolder, pollingTask);
      log.info("Polling mechanism started with interval {}ms", networkPollInterval);
   }



   /**
    * 🚀 Paralelna verzija NETWORK_DRIVE polling skeniranja.
    *
    * ⭐⭐⭐ KLJUČNA IZMENA: Implementacija SINGLE WRITER QUEUE modela ⭐⭐⭐
    */
   private void performPollingScanFullyOptimizedParallel(Path rootFolder) {

      log.info("Parallel polling scan for NETWORK_DRIVE...");

      // Broj worker threadova — CPU cores - 1
      final int workers = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);

      // Queue ograničenog kapaciteta (sprečava memory explosion)
      final BlockingQueue<Path> fileQueue = new ArrayBlockingQueue<>(20_000);

      final Path POISON = Paths.get("__POISON__");

      // ✅ Povećaj Scan ID NA POČETKU
      int currentScanId = ++scanCount;

      AtomicInteger processedFiles = new AtomicInteger(0);
      AtomicInteger newFiles = new AtomicInteger(0);
      AtomicInteger modifiedFiles = new AtomicInteger(0);
      AtomicInteger deletedFiles = new AtomicInteger(0);

      // ✅ WORKER POOL
      ExecutorService workersPool = Executors.newFixedThreadPool(workers);

      // ✅ 1. START WORKERS (CONSUMERS)
      for (int i = 0; i < workers; i++) {
         workersPool.submit(() -> {
            // ⭐⭐⭐ UKLONJENO: KREIRANJE LOKALNOG STORA I KONEKCIJE ⭐⭐⭐
            // SqliteFileStateStore localStateStore = null;
            try {
               // Instanciranje (koristimo globalni 'stateStore' za čitanje, ali ne i za pisanje)

               while (true) {
                  Path file = fileQueue.take();

                  // POISON pill → kraj za ovog workera
                  if (file.equals(POISON)) {
                     break;
                  }

                  try {
                     processedFiles.incrementAndGet();

                     long lastModified = Files.getLastModifiedTime(file).toMillis();
                     String absPath = file.toAbsolutePath().toString();
                     // za fajl, ovo vraca jednu te istu vrednost u svakom pozivu, i ne zavisi od toga da li je bilo promena
                     // na fajlu ili nije:
                     String hash = SqliteFileStateStore.pathHash(absPath);

                     // ✅ FAZA 1: ČITANJE STANJA za faj iz SQLite (Safe SELECT na globalnoj instanci)
                     // vraca last_modified iz SQLite db tabele, za fajl (to jest, hash od toga fajla)
                     // Ako ne nadje podatak za taj hash, vraca -1, sto znaci da podaci za taj fajl jos nisu zabelezni u bazi
                     long prev = stateStore.getPreviousModified(hash); // Koristi GLOBALNU, thread-safe metodu za čitanje

                     // ✅ FAZA 2: ODLUKA I PROCESIRANJE (Milvus)
                     // postaje true ako podaci za faj jos nisu zabelezni u SQLite (-1L), ili ako je u medjuvremenu promenjen:
                     boolean needsProcessing = (prev == -1L) || (lastModified > prev);
                     log.debug("file {}: prev modified (SQLite)={}, lastModified={}, needsProcessing={}", absPath, prev, lastModified, needsProcessing);

                     if (needsProcessing) {
                        if (prev == -1L) {// podaci za fajl ne posotje u SQLite
                           log.info("Network scan, no existing record for: {}", absPath);
                           newFiles.incrementAndGet();
                           processSingleFile(file, "NEW-POLLING");
                        }
                        else {// fajl je u medjvremenu promenjen
                           log.info("Network scan, file modified: {}", absPath);
                           modifiedFiles.incrementAndGet();
                           removeFileFromIndex(file);
                           processSingleFile(file, "MODIFIED-POLLING");
                        }
                     }

                     // ✅ FAZA 3: AŽURIRANJE STANJA (SQLite Pisanje - Slanje zahteva)
                     WriteTask task = new WriteTask(hash, absPath, lastModified, currentScanId);

                     // Šalje se u red i čeka se POVRATNA INFORMACIJA o uspehu/neuspehu pisanja, njega cita writeTask, i na kraji poziva
                     //SQLiteStateStore.doWriteTask()
                     writeQueue.put(task);

                     // Čekanje na odgovor (do 10 sekundi)
                     /*
                     try {
                        task.resultFuture.get(10, TimeUnit.SECONDS);
                     } catch (TimeoutException e) {
                        log.error("Error writing state to SQLite for file {}: {}", file, Util.getStackTraceStr(e));
                        // Možemo ponovo pokušati ili samo logovati grešku
                     }
                      */
                     // Ako se fajl nije promenio, ne radimo nista, samo je markiran kao viđen

                  } catch (Exception e) {
                     log.error("Error processing file {}: {}", file, Util.getStackTraceStr(e));
                  }
               }

            } catch (InterruptedException e) {
               Thread.currentThread().interrupt();
            } catch (Exception e) { // Hvatanje opštih grešaka (i SQLException od getPreviousModified)
               log.error("Worker failed: {}", e.getMessage());
            } finally {
               // ⭐⭐⭐ UKLONJENO: ZATVARANJE LOKALNE KONEKCIJE ⭐⭐⭐
               /*
               if (localStateStore != null) {
                  try {
                     // Finalizuj sve batch-eve (za svaki slučaj) i zatvori resurse
                     localStateStore.flushBatch();
                     localStateStore.close();
                  } catch (SQLException closeEx) {
                     log.error("⚠️ Failed to close local StateStore connection: {}", closeEx.getMessage());
                  }
               }
                */
            }
         });
      }

      // ✅ 2. PRODUCER THREAD — SAMO TRAVERSAL
      Thread producer = new Thread(() -> {
         // ... (Implementacija Producer Threada ostaje ista)
         Deque<Path> stack = new ArrayDeque<>();
         stack.push(rootFolder);

         while (!stack.isEmpty()) {
            Path currentDir = stack.pop();

            try (DirectoryStream<Path> stream = Files.newDirectoryStream(currentDir)) {
               for (Path entry : stream) {
                  try {
                     if (Files.isDirectory(entry)) {
                        if (!entry.getFileName().toString().equals(".docgpt_state")) {
                           stack.push(entry);
                        }
                     } else if (Files.isRegularFile(entry)) {
                        // Producer SAMO ubacuje u Queue
                        fileQueue.put(entry);
                     }
                  } catch (Exception inner) {
                     log.warn("Problem with entry {}: {}", entry, Util.getStackTraceStr(inner));
                  }
               }
            } catch (IOException e) {
               log.error("Error scanning {}: {}", currentDir, Util.getStackTraceStr(e));
            }
         }

         // ✅ Ubacujemo POISON za svakog workera
         try {
            for (int i = 0; i < workers; i++) {
               fileQueue.put(POISON);
            }
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
         }

         log.info("Producer traversal complete");

      }, "Producer-NetworkTraversal");

      producer.start();

      // ✅ 3. Sačekaj PRODUCER
      try {
         producer.join();
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      }

      // ✅ 4. Sačekaj WORKERS da obrade SVE fajlove
      workersPool.shutdown();
      try {
         workersPool.awaitTermination(5, TimeUnit.DAYS);
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      }

      // 5. Flush — čekamo da writer zaista commituje sve WriteTask-ove ovog scana
      WriteTask pollFlushTask = new WriteTask("FLUSH", "", -1, -1);
      try {
         log.info("Sending flush signal to writer thread after polling scan...");
         writeQueue.put(pollFlushTask);
         pollFlushTask.resultFuture.get(30, TimeUnit.SECONDS);
         log.info("Polling flush complete. Writer Thread continues running.");
      } catch (Exception e) {
         log.error("Flush failed or timed out: {}", e.getMessage());
      }
      // ✅ 6. CLEANUP SADA SIGURNO NEĆE OBRISATI AKTIVNE FAJLOVE
      try {
         // ⭐⭐⭐ KORISTI LOKALNU KONEKCIJU ZA CLEANUP ⭐⭐⭐

         // Stvori lokalnu konekciju koja će se koristiti SAMO za cleanup
         // Ne diraj GLOBALNI stateStore koji se koristi za periodicno citanje!
         SqliteFileStateStore cleanupStore = null;

         try {
            // Otvori novu konekciju za CLEANUP
            cleanupStore = new SqliteFileStateStore(dbFile);

            while (true) {
               // Koristi LOKALNI 'cleanupStore'
               List<String> deleted = cleanupStore.cleanupNotSeen(currentScanId, CLEANUP_BATCH);
               if (deleted.isEmpty()) {
                  break;
               }

               for (String path : deleted) {
                  try {
                     removeFileFromIndex(Paths.get(path));
                     deletedFiles.incrementAndGet();
                  } catch (Exception e) {
                     log.warn("Error removing from index {}: {}", path, Util.getStackTraceStr(e));
                  }
               }

               Thread.sleep(30);
            }
         } finally {
            // ZATVORI LOKALNI STATE STORE NAKON CLEANUP-a
            if (cleanupStore != null) {
               // OBAVEZNO KORISTI try-with-resources ili ovaj finally blok
               cleanupStore.close();
               // NEMA stateStore = null; jer je ovo LOKALNA varijabla.
            }
         }
      } catch (Exception e) {
         log.error("Critical error in CLEANUP phase", e);
      }

      log.info("Parallel NETWORK_DRIVE scan complete: {} files, {} new, {} modified, {} deleted",
               processedFiles.get(), newFiles.get(), modifiedFiles.get(), deletedFiles.get());
   }

   private int scanCount = 0;





   /**
    * Drži main thread živim dok se aplikacija ne zaustavi ručno
    */
   private static void keepMainThreadAlive() {
      // ... (Implementacija keepMainThreadAlive ostaje ista)
      try {
         Thread.currentThread().join();
      } catch (InterruptedException e) {
         log.info("Main thread interrupted, shutting down...");
         Thread.currentThread().interrupt();
      }
   }
   /**
    * RESENJE ZA  java.nio.channels.UnsupportedAddressTypeException: null
    * je u pom.xml, treba dodati:
    * <transformer implementation="org.apache.maven.plugins.shade.resource.ServicesResourceTransformer"/>
    */
   public void initialize() {
      // ... (Implementacija initialize ostaje ista)
      log.info("Initializing Milvus connection...");
      connectToMilvus();
      waitForMilvusReady();
      initializeCollection();
      this.documentProcessor = new DocumentProcessor(milvusHost, milvusPort, collectionName, milvusClient);
      log.info("DocumentProcessor initialized successfully");
   }

   /**
    * Elegantno zaustavljanje svih resursa - AŽURIRANO
    */
   private void shutdown() {
      log.info("Stopping all resources...");

      // ⭐⭐⭐ PROMENA: Šaljemo SHUTDOWN_POISON umesto običnog ⭐⭐⭐
      if ((writerThread != null) && writerThread.isAlive()) {
         try {
            log.info("Sending SHUTDOWN_POISON to writer thread...");
            writeQueue.put(WriteTask.SHUTDOWN_POISON);
            writerThread.join(TimeUnit.MINUTES.toMillis(1));
            log.info("Writer Thread stopped gracefully");
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Writer Thread interrupted during shutdown");
         }
      }
      // ⭐⭐⭐ OBAVEZNO ZATVORI DOCUMENT PROCESSOR ⭐⭐⭐
      // ... (Ostala implementacija shutdown ostaje ista)
      // Oslobađa embedding model resurse i memoriju
      if (documentProcessor != null) {
         documentProcessor.close();
      }

      // ⭐⭐⭐ ZATVORI DIRECTORY WATCHER ⭐⭐⭐
      if (directoryWatcher != null) {
         try {
            directoryWatcher.close();
            log.info("DirectoryWatcher stopped gracefully");
         } catch (IOException e) {
            log.error("Error closing DirectoryWatcher", e);
         }
      }

      // ⭐⭐⭐ OTKAŽI SVE ZAKAZANE TASK-OVE ⭐⭐⭐
      for (ScheduledFuture<?> task : scheduledTasks.values()) {
         if (!task.isDone()) {
            task.cancel(false);
         }
      }
      scheduledTasks.clear();

      // Zaustavi file processor
      fileProcessor.shutdown();
      try {
         if (!fileProcessor.awaitTermination(5, TimeUnit.SECONDS)) {
            fileProcessor.shutdownNow();
         }
      } catch (InterruptedException e) {
         fileProcessor.shutdownNow();
         Thread.currentThread().interrupt();
      }

      if (milvusClient != null) {
         milvusClient.close();
         log.info("Milvus connection closed");
      }

      // ⭐⭐⭐ ZATVORI KONEKCIJU ZA ČITANJE ⭐⭐⭐
      if (stateStore != null) {
         try {
            stateStore.close();
         } catch (SQLException e) {
            log.error("Error closing stateStore (read) connection", e);
         }
      }

      log.info("Service stopped successfully");
   }

   private void connectToMilvus() {
      // ... (Implementacija connectToMilvus ostaje ista)
      try {
         // ⭐⭐⭐ MODIFIKOVANO: Koristi environment vrednosti ⭐⭐⭐



         milvusClient = new MilvusServiceClient(
                  ConnectParam.newBuilder()
                  .withHost(milvusHost)
                  .withPort(milvusPort)
                  .build()
                  );
         log.info("Connected to Milvus at {}:{}", milvusHost, milvusPort);
      } catch (Exception e) {
         log.error("Error connecting to Milvus", e);
         throw new RuntimeException("Milvus connection failed", e);
      }
   }

   private void waitForMilvusReady() {
      // ... (Implementacija waitForMilvusReady ostaje ista)
      int timeoutMs = 120000; // 2 minuta
      int checkIntervalMs = 5000; // 5 sekundi
      long startTime = System.currentTimeMillis();

      while ((System.currentTimeMillis() - startTime) < timeoutMs) {
         if (isMilvusReady()) {
            log.info("Milvus is ready");
            return;
         }
         log.info("Waiting for Milvus to be ready...");
         try {
            Thread.sleep(checkIntervalMs);
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for Milvus", e);
         }
      }
      throw new RuntimeException("Milvus did not start within the expected time");
   }

   private boolean isMilvusReady() {
      // ... (Implementacija isMilvusReady ostaje ista)
      try {
         R<GetVersionResponse> response = milvusClient.getVersion();
         return response.getStatus() == R.Status.Success.getCode();
      } catch (Exception e) {
         return false;
      }
   }

   private void initializeCollection() {
      // ... (Implementacija initializeCollection ostaje ista)
      log.info("Checking if collection exists: {}", collectionName);

      try {
         R<Boolean> collectionExistsResponse = milvusClient.hasCollection(
                  HasCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .build()
                  );

         if (collectionExistsResponse.getStatus() != R.Status.Success.getCode()) {
            throw new RuntimeException("Error checking collection: " + collectionExistsResponse.getMessage());
         }

         boolean collectionExists = collectionExistsResponse.getData();

         if (!collectionExists) {
            log.info("Collection {} does not exist. Creating...", collectionName);
            createCollection();
            createIndex();
            log.info("Collection {} created successfully", collectionName);
         } else {
            log.info("Collection {} already exists", collectionName);
         }

      } catch (Exception e) {
         log.error("Error initializing collection", e);
         throw new RuntimeException("Collection initialization failed", e);
      }
   }

   private void createCollection() {
      // ... (Implementacija createCollection ostaje ista)
      try {
         // Definišemo field-eve za kolekciju sa većim max_length za content_type
         FieldType idField = FieldType.newBuilder()
                  .withName("id")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(36)
                  .withPrimaryKey(true)
                  .withAutoID(false)
                  .build();

         FieldType documentIdField = FieldType.newBuilder()
                  .withName("document_id")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(36)
                  .build();

         FieldType documentNameField = FieldType.newBuilder()
                  .withName("document_name")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(255)
                  .build();

         // ⭐⭐⭐ POVEĆAJTE MAX_LENGTH SA 50 NA 100 ⭐⭐⭐
         FieldType contentTypeField = FieldType.newBuilder()
                  .withName("content_type")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(100) // Povećano sa 50 na 100
                  .build();

         FieldType chunkIndexField = FieldType.newBuilder()
                  .withName("chunk_index")
                  .withDataType(DataType.Int32)
                  .build();

         FieldType textField = FieldType.newBuilder()
                  .withName("text")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(16384)
                  .build();

         FieldType embeddingField = FieldType.newBuilder()
                  .withName("embedding_vector")
                  .withDataType(DataType.FloatVector)
                  .withDimension(384)
                  .build();

         FieldType indexedAtField = FieldType.newBuilder()
                  .withName("indexed_at")
                  .withDataType(DataType.Int64)
                  .build();

         FieldType filePathField = FieldType.newBuilder()
                  .withName("file_path")
                  .withDataType(DataType.VarChar)
                  .withMaxLength(500) // Dovoljno za putanje
                  .build();

         // Kreiraj kolekciju
         CreateCollectionParam createCollectionParam = CreateCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withDescription("Document chunks for semantic search")
                  .withShardsNum(2)
                  .addFieldType(idField)
                  .addFieldType(documentIdField)
                  .addFieldType(documentNameField)
                  .addFieldType(filePathField)
                  .addFieldType(contentTypeField)
                  .addFieldType(chunkIndexField)
                  .addFieldType(textField)
                  .addFieldType(embeddingField)
                  .addFieldType(indexedAtField)
                  .build();

         milvusClient.createCollection(createCollectionParam);

      } catch (Exception e) {
         log.error("Error creating collection", e);
         throw new RuntimeException("Collection creation failed", e);
      }
   }
   private void createIndex() {
      // ... (Implementacija createIndex ostaje ista)
      try {
         // Kreiraj index za embedding vektore (za brzu pretragu)
         CreateIndexParam createIndexParam = CreateIndexParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withFieldName("embedding_vector")
                  .withIndexType(IndexType.IVF_FLAT)
                  .withMetricType(MetricType.COSINE)
                  .withExtraParam("{\"nlist\":1024}")
                  .build();

         milvusClient.createIndex(createIndexParam);

         // Opciono: index za document_id za brže filtriranje
         CreateIndexParam documentIdIndex = CreateIndexParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withFieldName("document_id")
                  .withIndexType(IndexType.TRIE)
                  .build();

         milvusClient.createIndex(documentIdIndex);

         log.info("Indexes created successfully");

      } catch (Exception e) {
         log.error("Error creating index", e);
         throw new RuntimeException("Index creation failed", e);
      }
   }

   /**
    * Uklanja sve podatke iz Milvus kolekcije sa boljim error handling-om
    */
   public void removeDataFromMilvusCollection() {
      // ... (Implementacija removeDataFromMilvusCollection ostaje ista)
      try {
         log.info("Starting data deletion from collection: {}", collectionName);

         // 1. PROVERI DA LI KOLEKCIJA POSTOJI
         R<Boolean> existsResponse = milvusClient.hasCollection(
                  HasCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .build()
                  );

         if (!existsResponse.getData()) {
            log.info("Collection {} does not exist, nothing to delete", collectionName);
            return;
         }

         // 2. UCITAJ KOLEKCIJU U MEMORIJU
         log.info("Loading collection into memory...");
         // Correct way to load collection and check result
         R<RpcStatus> loadResponse = milvusClient.loadCollection(
                  LoadCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .build()
                  );

         if (loadResponse.getStatus() != R.Status.Success.getCode()) {
            log.error("Failed to load collection: {}", loadResponse.getMessage());
            return;
         }
         log.info("Collection {} successfully loaded into memory", collectionName);


         // 3. SAČEKAJ MALO DA SE KOLEKCIJA POTPUNO UCITA
         Thread.sleep(1000);

         // 4. IZVRŠI BRISANJE SVIH PODATAKA
         log.info("Deleting all data from collection...");
         String deleteExpr = "id != \"\""; // Briše apsolutno sve

         R<MutationResult> response = milvusClient.delete(
                  DeleteParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withExpr(deleteExpr)
                  .build()
                  );

         if (response.getStatus() == R.Status.Success.getCode()) {
            long deletedCount = response.getData().getDeleteCnt();
            log.info("Successfully deleted {} records from collection {}", deletedCount, collectionName);
         } else {
            log.error("Error deleting data: {}", response.getMessage());
         }

      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
         log.error("Deletion interrupted", e);
      } catch (Exception e) {
         log.error("Unexpected error deleting data", e);
      } finally {
         // Opciono: release kolekcije ako želiš da oslobodiš memoriju
         try {
            milvusClient.releaseCollection(
                     ReleaseCollectionParam.newBuilder()
                     .withCollectionName(collectionName)
                     .build()
                     );
         } catch (Exception e) {
            log.error("Failed to release collection", e);
         }
      }
   }
   public void processExistingFiles(Path rootPath) {
      log.info("Starting initial processing of existing files (parallel + SQLite)...");

      // Broj worker threadova — koristi sve dostupne jezgre osim 1 (za producer)
      final int workers = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
      log.info("Worker threads: {}", workers);

      // Queue sa ograničenim kapacitetom sprečava nekontrolisano punjenje memorije
      final BlockingQueue<Path> fileQueue = new ArrayBlockingQueue<>(20_000);

      // Specijalni POISON pill — signal workerima da završe posao
      final Path POISON = Paths.get("__POISON__SIGNAL__");

      AtomicLong processedCount = new AtomicLong(0);
      AtomicLong newCount = new AtomicLong(0);
      AtomicLong modifiedCount = new AtomicLong(0);

      // Povećaj scanCount (ako je prva inicijalizacija, biće 1)
      int currentScanId = ++scanCount;


      // ✅ PRODUCER — skenira foldere i ubacuje fajlove u queue
      // ... (PRODUCER ostaje isti) ...
      Thread producer = new Thread(() -> {
         try {
            Deque<Path> stack = new ArrayDeque<>();
            stack.push(rootPath);

            while (!stack.isEmpty()) {
               Path currentDir = stack.pop();
               log.debug("Traversal: {}", currentDir);

               try (DirectoryStream<Path> stream = Files.newDirectoryStream(currentDir)) {
                  for (Path entry : stream) {
                     try {
                        if (Files.isDirectory(entry)) {
                           if (!entry.getFileName().toString().equals(".docgpt_state")) {
                              stack.push(entry);
                           }
                        } else if (Files.isRegularFile(entry)) {
                           // ubaci fajl u radni queue (ako je pun — čeka)
                           fileQueue.put(entry);
                        }
                     } catch (Exception inner) {
                        log.warn("Problem with entry {}: {}", entry, inner.getMessage());
                     }
                  }
               } catch (IOException e) {
                  log.error("Error traversing directory {}: {}", currentDir, Util.getStackTraceStr(e));
               }
            }

            // ✅ Kada je traversal gotov — ubaci poison pill za svakog workera
            for (int i = 0; i < workers; i++) {
               fileQueue.put(POISON);
            }

            log.info("Producer thread finished traversal");

         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Producer interrupted");
         }
      }, "Producer-FileTraversal");

      producer.start();

      // ✅ CONSUMERS – paralelno obrađuju fajlove
      ExecutorService workersPool = Executors.newFixedThreadPool(workers);

      for (int i = 0; i < workers; i++) {
         workersPool.submit(() -> {
            // ⭐⭐⭐ UKLONJENO: LOKALNA KONEKCIJA ⭐⭐⭐
            // SqliteFileStateStore localStateStore = null;
            try {
               // Koristimo globalnu stateStore instancu za čitanje

               while (true) {
                  Path file = fileQueue.take();

                  // POISON PILL = kraj za ovog workera
                  if (file.equals(POISON)) {
                     break;
                  }

                  long index = processedCount.incrementAndGet();
                  if ((index % 10_000) == 0) {
                     log.info("Files processed: {}", index);
                  }

                  try {
                     // ✅ OBAVEZNO PREBACIVANJE LOGIKE NA SINGLE WRITER QUEUE
                     long lastModified = Files.getLastModifiedTime(file).toMillis();
                     String absPath = file.toAbsolutePath().toString();
                     String hash = SqliteFileStateStore.pathHash(absPath);

                     // 1. Čitanje (SELECT) je thread-safe
                     long prev = stateStore.getPreviousModified(hash); // Koristi GLOBALNU, thread-safe metodu za čitanje

                     // 2. Procesiranje (Milvus)
                     // ✅ NOVI FAJL / MODIFIKOVAN (opcionalno procesiranje)
                     if (prev == -1L) {
                        newCount.incrementAndGet();
                        processSingleFile(file, "NEW-INITIAL");
                     } else if (lastModified > prev) {
                        modifiedCount.incrementAndGet();
                        removeFileFromIndex(file);
                        processSingleFile(file, "MODIFIED-INITIAL");
                     }

                     // 3. Pisanje (UPDATE/INSERT u SqLite) - Slanje posla u red
                     WriteTask task = new WriteTask(hash, absPath, lastModified, currentScanId);
                     writeQueue.put(task);
                     log.debug("Task queued to writeQueue for SQLite: {}", task);

                     // Čekanje na odgovor (obavezno, jer nam treba garancija upisa za dalji rad)
                     /*
                     try {
                        task.resultFuture.get(10, TimeUnit.SECONDS);
                     } catch (TimeoutException e) {
                        log.error("❌ Greška pri pisanju stanja u SQLite za fajl {}: {}", file, Util.getStackTraceStr(e));
                        // Ako se desi greška pri pisanju, ovo je ozbiljno i Worker thread bi trebalo da prijavi.
                     }
                      */


                  } catch (Exception ex) {
                     log.error("Error processing file {}: {}", file, Util.getStackTraceStr(ex));
                     ex.printStackTrace();
                  }
               }

            } catch (InterruptedException e) {
               Thread.currentThread().interrupt();
               log.warn("Worker thread interrupted");
            } finally {
               // ⭐⭐⭐ UKLONJENO: ZATVARANJE LOKALNE KONEKCIJE ⭐⭐⭐
               /*
               if (localStateStore != null) {
                  try{
                     localStateStore.flushBatch();
                     localStateStore.close();
                  }catch(Exception e) {
                     log.error("Greška pri zatvaranju worker DB konekcije", e);
                  };
               }
                */
            }
         });
      }

      // ✅ Čekamo producer thread
      try {
         producer.join();
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      }

      // ✅ Čekamo workers
      workersPool.shutdown();
      try {
         workersPool.awaitTermination(7, TimeUnit.DAYS); // dovoljno za sve
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      }

      // Flush — čekamo da writer zaista commituje sve WriteTask-ove inicijalnog scana
      WriteTask initialFlushTask = new WriteTask("FLUSH", "", -1, -1);
      try {
         log.info("Sending flush signal to writer thread...");
         writeQueue.put(initialFlushTask);
         initialFlushTask.resultFuture.get(30, TimeUnit.SECONDS);
         log.info("Flush complete. Writer Thread continues running.");
      } catch (Exception e) {
         log.error("Flush failed or timed out: {}", e.getMessage());
      }

      long total = processedCount.get();
      long indexed = newCount.get() + modifiedCount.get();
      log.info("=================================================");
      log.info("Initial indexing complete.");
      log.info("  Scanned: {}  |  New: {}  |  Modified: {}  |  Unchanged: {}",
               total, newCount.get(), modifiedCount.get(), total - indexed);
      log.info("=================================================");

      // ⭐⭐⭐ UKLONJENO: stateStore.flushBatch() ⭐⭐⭐
      // Nema potrebe za globalnim flushom, jer je Writer Thread već flushevao i zatvorio konekciju
      // prilikom primanja POISON PILL-a.
   }
   /**
    * Glavna metoda za procesiranje pojedinačnog fajla
    */
   private void processSingleFile(Path filePath, String eventType) {
      if (documentProcessor == null) {
         throw new IllegalStateException("DocumentProcessor nije inicijalizovan — pozovi initialize() pre pokretanja workera");
      }
      log.info("Processing file [{}]: {}", eventType, filePath);

      try {
         // 1. PROVERA VELIČINE FAJLA - sprečava OutOfMemoryError
         long fileSize = Files.size(filePath);
         if (fileSize > (50 * 1024 * 1024)) { // 50MB limit za bezbednost
            log.warn("File too large for processing ({} MB): {}",
                     fileSize / (1024 * 1024), filePath);
            return;
         }

         // 2. PRONAĐI PARSER ZA DATI FORMAT
         Optional<DocumentParser> parserOpt = parserFactory.getParser(filePath);
         if (parserOpt.isEmpty()) {
            log.warn("No supported parser for file: {}", filePath);
            return;
         }

         // 3. PARSIRAJ SADRŽAJ IZ FAJLA
         DocumentParser parser = parserOpt.get();
         String content = parser.parseContent(filePath);

         if ((content == null) || content.trim().isEmpty()) {
            log.warn("File is empty: {}", filePath);
            return;
         }

         log.info("   Content read ({} characters)", content.length());

         // 4. GENERIŠI JEDINSTVENI DOCUMENT ID:

         // Koristi hash fajla i timestamp za jedinstvenost
         String documentId = generateDocumentId(filePath);

         // 5. PROSLEDI LANGCHAIN4J PROCESSOR-U - OVO JE SRŽ INTEGRACIJE!
         // - Deli tekst na segmente
         // - Generiše embedding vektore
         // - Čuva u Milvus

         documentProcessor.processDocument(content, filePath, documentId);

         log.info("   File indexed successfully: {}", filePath);

      } catch (DocumentParseException e) {
         log.error("   Error parsing file {}: {}", filePath, Util.getStackTraceStr(e));
      } catch (IOException e) {
         log.error("   I/O error processing file {}: {}", filePath, Util.getStackTraceStr(e));
      } catch (Throwable e) {
         log.error("   Unexpected error processing file {}: {}", filePath, Util.getStackTraceStr(e));
      }

   }

   /**
    * Generiše jedinstveni ID za dokument na osnovu putanje i vremena
    * Ovo osigurava da se isti fajl može ponovo procesirati ako se promeni
    */
   private String generateDocumentId(Path filePath) {
      // ... (Implementacija generateDocumentId ostaje ista)
      String filePathStr = filePath.toAbsolutePath().toString();
      int fileHash = filePathStr.hashCode();
      long timestamp = System.currentTimeMillis();

      // Kombinacija hash-a i vremena osigurava jedinstvenost čak i za iste fajlove
      return String.format("doc_%d_%d", Math.abs(fileHash), timestamp);
   }
   /**
    * Uklanja fajl iz indeksa (placeholder za Milvus integraciju)
    */

   private void removeFileFromIndex(Path filePath) {
      // ... (Implementacija removeFileFromIndex ostaje ista)
      try {
         String filePathStr = filePath.toString();
         log.info("Removing file from index: {}", filePathStr);

         // ⭐⭐⭐ ESCAPE BACKSLASHEVE U PUTANJI ⭐⭐⭐
         String escapedFilePath = filePathStr.replace("\\", "\\\\");

         // UCITAJ KOLEKCIJU
         R<RpcStatus> loadResponse = milvusClient.loadCollection(
                  LoadCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .build()
                  );

         if (loadResponse.getStatus() != R.Status.Success.getCode()) {
            log.error("Cannot load collection: {}", loadResponse.getMessage());
            return;
         }

         // ⭐⭐⭐ KORISTI ESCAPED PUTANJU U EXPRESSION-U ⭐⭐⭐
         String deleteExpr = String.format("file_path == \"%s\"", escapedFilePath);
         log.info("Delete expression: {}", deleteExpr);

         R<MutationResult> response = milvusClient.delete(
                  DeleteParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withExpr(deleteExpr)
                  .build()
                  );

         if (response.getStatus() == R.Status.Success.getCode()) {
            long deletedCount = response.getData().getDeleteCnt();
            log.info("Deleted {} segments for file: {}", deletedCount, filePathStr);
         } else {
            log.error("Error deleting: {}", response.getMessage());
         }

      } catch (Exception e) {
         log.error("Error removing file from index: {}", filePath, Util.getStackTraceStr(e));
      }
   }






   /**
    * Uklanja ceo direktorijum iz indeksa (placeholder za Milvus integraciju)
    */
   private void removeDirectoryFromIndex(Path directoryPath) {
      try {
         String directoryPathStr = directoryPath.toString();
         log.info("Removing directory from index: {}", directoryPathStr);

         // Dodaj separator na kraju da ne bi matchovao sibling direktorijume sa sličnim prefiksom
         String dirPrefix = directoryPathStr.endsWith(java.io.File.separator)
                  ? directoryPathStr
                  : directoryPathStr + java.io.File.separator;

         String escapedDirPrefix = dirPrefix.replace("\\", "\\\\");

         R<RpcStatus> loadResponse = milvusClient.loadCollection(
                  LoadCollectionParam.newBuilder()
                  .withCollectionName(collectionName)
                  .build()
                  );

         if (loadResponse.getStatus() != R.Status.Success.getCode()) {
            log.error("Cannot load collection: {}", loadResponse.getMessage());
            return;
         }

         String deleteExpr = String.format("file_path like \"%s%%\"", escapedDirPrefix);
         log.info("Delete expression: {}", deleteExpr);

         R<MutationResult> response = milvusClient.delete(
                  DeleteParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withExpr(deleteExpr)
                  .build()
                  );

         if (response.getStatus() == R.Status.Success.getCode()) {
            long deletedCount = response.getData().getDeleteCnt();
            log.info("Deleted {} segments for directory: {}", deletedCount, directoryPathStr);
         } else {
            log.error("Error deleting directory: {}", response.getMessage());
         }

      } catch (Exception e) {
         log.error("Error removing directory from index: {}", directoryPath, Util.getStackTraceStr(e));
      }
   }
}