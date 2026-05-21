package docgpt.docindexing;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class RecursiveDirectoryWatcher implements AutoCloseable {
   private final Path rootDir;
   private final WatchService watcher;
   private final ScheduledExecutorService scheduler;
   private final ExecutorService watcherWorker;

   // map watch key -> dir being watched
   private final ConcurrentMap<WatchKey, Path> keyToDir = new ConcurrentHashMap<>();
   // map dir -> watch key (for quick unregister)
   private final ConcurrentMap<Path, WatchKey> dirToKey = new ConcurrentHashMap<>();

   // pending file stability checks: fullPath -> future
   private final ConcurrentMap<Path, ScheduledFuture<?>> pendingChecks = new ConcurrentHashMap<>();

   // params
   private final long checkIntervalMs;
   private final int stableCount;

   public RecursiveDirectoryWatcher(Path rootDir, long checkIntervalMs, int stableCount) throws IOException {
      this.rootDir = Objects.requireNonNull(rootDir);
      this.watcher = rootDir.getFileSystem().newWatchService();
      this.scheduler = Executors.newScheduledThreadPool(Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
      this.watcherWorker = Executors.newSingleThreadExecutor(r -> {
         Thread t = new Thread(r, "RecursiveDirectoryWatcher-Thread");
         t.setDaemon(false);
         return t;
      });
      this.checkIntervalMs = checkIntervalMs;
      this.stableCount = stableCount;

      // register existing tree
      registerAll(rootDir);
   }

   // register single dir
   private void register(Path dir) throws IOException {
      if (dirToKey.containsKey(dir))
      {
         return; // already registered
      }
      WatchKey key = dir.register(watcher, ENTRY_CREATE, ENTRY_MODIFY, ENTRY_DELETE);
      keyToDir.put(key, dir);
      dirToKey.put(dir, key);
      // Uncomment for debug:
      // System.out.println("Registered: " + dir);
   }

   // register dir and all subdirs
   private void registerAll(final Path start) throws IOException {
      if (!Files.exists(start) || !Files.isDirectory(start)) {
         return;
      }
      Files.walkFileTree(start, new SimpleFileVisitor<>() {
         @Override
         public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
            register(dir);
            return FileVisitResult.CONTINUE;
         }
      });
   }

   // unregister a directory (if present)
   private void unregister(Path dir) {
      WatchKey key = dirToKey.remove(dir);
      if (key != null) {
         key.cancel();
         keyToDir.remove(key);
         // System.out.println("Unregistered: " + dir);
      }
      // cancel pending checks for files under this dir
      for (Path p : pendingChecks.keySet()) {
         if (p.startsWith(dir)) {
            ScheduledFuture<?> f = pendingChecks.remove(p);
            if (f != null) {
               f.cancel(false);
            }
         }
      }
   }

   public void start() {
      watcherWorker.submit(this::processEvents);
   }

   private void processEvents() {
      try {
         while (true) {
            WatchKey key;
            try {
               key = watcher.take();
            } catch (InterruptedException ie) {
               Thread.currentThread().interrupt();
               break;
            }

            Path dir = keyToDir.get(key);
            if (dir == null) {
               // unknown key (shouldn't normally happen) -> reset and continue
               key.reset();
               continue;
            }

            for (WatchEvent<?> event : key.pollEvents()) {
               WatchEvent.Kind<?> kind = event.kind();

               if (kind == StandardWatchEventKinds.OVERFLOW) {
                  // overflow: all bets off for some events; continue
                  continue;
               }

               @SuppressWarnings("unchecked")
               WatchEvent<Path> ev = (WatchEvent<Path>) event;
               Path name = ev.context();
               Path child = dir.resolve(name);

               if (kind == ENTRY_CREATE) {
                  try {
                     if (Files.isDirectory(child)) {
                        // new directory created: register it and all its subdirs
                        registerAll(child);
                        onDirectoryCreated(child);
                     } else {
                        // new file: schedule stability checker (debounce)
                        scheduleStabilityCheck(child);
                     }
                  } catch (IOException ioe) {
                     // log and continue
                     onError("Error registering new path: " + child, ioe);
                  }
               } else if (kind == ENTRY_MODIFY) {
                  try {
                     if (!Files.isDirectory(child)) {
                        // modified file: (re)schedule stability check
                        scheduleStabilityCheck(child);
                     }
                  } catch (Exception e) {
                     onError("Error on modify event for: " + child, e);
                  }
               } else if (kind == ENTRY_DELETE) {
                  // could be file or directory
                  // If it's a directory, unregister watchers for it (and nested)
                  // Note: at this moment Files.exists(child) == false
                  if (dirToKey.containsKey(child)) {
                     // a registered directory was deleted
                     unregister(child);
                     onDirectoryDeleted(child);
                  } else {
                     // file deleted: cancel any pending stability checks and notify
                     ScheduledFuture<?> f = pendingChecks.remove(child);
                     if (f != null) {
                        f.cancel(false);
                     }
                     onFileDeleted(child);
                  }
               }
            }

            boolean valid = key.reset();
            if (!valid) {
               // key is no longer valid (directory deleted or inaccessible) -> remove mapping
               Path removed = keyToDir.remove(key);
               if (removed != null) {
                  dirToKey.remove(removed);
                  // remove any pending checks under this removed dir
                  for (Path p : pendingChecks.keySet()) {
                     if (p.startsWith(removed)) {
                        ScheduledFuture<?> f = pendingChecks.remove(p);
                        if (f != null) {
                           f.cancel(false);
                        }
                     }
                  }
                  onDirectoryDeleted(removed);
               }
            }
         }
      } finally {
         try { close(); } catch (Exception ignored) {}
      }
   }

   private void scheduleStabilityCheck(Path file) {
      // cancel previous if exists
      ScheduledFuture<?> prev = pendingChecks.get(file);
      if ((prev != null) && !prev.isDone()) {
         prev.cancel(false);
      }
      StabilityChecker checker = new StabilityChecker(file);
      ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(checker, 0, checkIntervalMs, TimeUnit.MILLISECONDS);
      pendingChecks.put(file, future);
   }

   private class StabilityChecker implements Runnable {
      private final Path path;
      private long lastSize = -1L;
      private int stableCounter = 0;

      StabilityChecker(Path path) { this.path = path; }

      @Override
      public void run() {
         try {
            if (!Files.exists(path)) {
               // file disappeared (deleted/moved) — cancel self
               cancelSelf();
               pendingChecks.remove(path);
               return;
            }
            if (Files.isDirectory(path)) {
               // this shouldn't normally happen for file checks, cancel
               cancelSelf();
               pendingChecks.remove(path);
               return;
            }

            long size = Files.size(path);
            if (size == lastSize) {
               stableCounter++;
            } else {
               stableCounter = 0;
               lastSize = size;
            }

            if (stableCounter >= stableCount) {
               // try to open for read to be extra safe
               try (var is = Files.newInputStream(path)) {
                  // success -> file considered ready
               } catch (IOException ioe) {
                  // cannot open yet; will retry later
                  return;
               }

               // file is stable and readable -> fire handler and cleanup
               cancelSelf();
               pendingChecks.remove(path);
               onFileCreatedOrModified(path);
            }
         } catch (IOException ex) {
            onError("I/O error while checking file: " + path, ex);
            cancelSelf();
            pendingChecks.remove(path);
         }
      }

      private void cancelSelf() {
         ScheduledFuture<?> f = pendingChecks.get(path);
         if (f != null) {
            f.cancel(false);
         }
      }
   }

   // ---- Hook methods to override / implement ----
   protected void onFileCreatedOrModified(Path path) {
      System.out.println("FILE READY: " + path);
   }

   protected void onFileDeleted(Path path) {
      System.out.println("FILE DELETED: " + path);
   }

   protected void onDirectoryCreated(Path path) {
      System.out.println("DIRECTORY CREATED: " + path);
   }

   protected void onDirectoryDeleted(Path path) {
      System.out.println("DIRECTORY DELETED/UNREGISTERED: " + path);
   }

   protected void onError(String message, Exception e) {
      System.err.println(message);
      if (e != null) {
         e.printStackTrace(System.err);
      }
   }

   @Override
   public void close() throws IOException {
      try { watcher.close(); } catch (IOException ignored) {}
      // cancel scheduled tasks
      for (ScheduledFuture<?> f : pendingChecks.values()) {
         if (f != null) {
            f.cancel(false);
         }
      }
      pendingChecks.clear();

      // cancel and clear keys
      for (WatchKey k : keyToDir.keySet()) {
         k.cancel();
      }
      keyToDir.clear();
      dirToKey.clear();

      scheduler.shutdownNow();
      watcherWorker.shutdownNow();
   }

   // ---- simple example / test-run ----
   public static void main(String[] args) throws Exception {
      Path watched = Paths.get("D:/backup"); // prilagodi po potrebi
      if (!Files.exists(watched)) {
         Files.createDirectories(watched);
      }

      RecursiveDirectoryWatcher watcher = new RecursiveDirectoryWatcher(watched, 500, 3) {
         @Override
         protected void onFileCreatedOrModified(Path path) {
            System.out.println("[HANDLER] File ready: " + path);
            // stavi ovde obradu fajla (parsiranje, premestanje, itd.)
         }

         @Override
         protected void onFileDeleted(Path path) {
            System.out.println("[HANDLER] File deleted: " + path);
         }

         @Override
         protected void onDirectoryCreated(Path path) {
            System.out.println("[HANDLER] Dir created: " + path);
         }

         @Override
         protected void onDirectoryDeleted(Path path) {
            System.out.println("[HANDLER] Dir deleted/unregistered: " + path);
         }

         @Override
         protected void onError(String message, Exception e) {
            System.err.println("[ERROR] " + message);
         }
      };

      watcher.start();
      System.out.println("Watching recursively: " + watched.toAbsolutePath());
      // process will keep running; hit Ctrl-C to stop (or add your shutdown hook)
      Runtime.getRuntime().addShutdownHook(new Thread(() -> {
         try {
            watcher.close();
         } catch (IOException ignored) {}
      }));
   }
}
