package docgpt.docindexing.parser;


import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Factory klasa za upravljanje parserima dokumenata
 */
public class DocumentParserFactory {
   private static final Logger log = LoggerFactory.getLogger(DocumentParserFactory.class);

   private final List<DocumentParser> parsers;

   public DocumentParserFactory() {
      // Inicijalizuj sve dostupne parsere
      this.parsers = Arrays.asList(
               new PdfDocumentParser(),
               new DocxDocumentParser(),
               new TextDocumentParser()
               // Dodaj nove parsere ovde kasnije
               );

      // Sortiraj po prioritetu (viši prvo)
      this.parsers.sort((p1, p2) -> Integer.compare(p2.getPriority(), p1.getPriority()));

      log.info("Inicijalizovano {} parsera dokumenata", parsers.size());
   }

   /**
    * Pronalazi odgovarajući parser za fajl
    */
   public Optional<DocumentParser> getParser(Path filePath) {
      try {
         String fileName = filePath.getFileName().toString();
         String fileExtension = getFileExtension(fileName);
         String mimeType = Files.probeContentType(filePath);

         log.debug("Tražim parser za fajl: {} (ekstenzija: {}, MIME: {})",
                  fileName, fileExtension, mimeType);

         Optional<DocumentParser> parser = parsers.stream()
                  .filter(p -> p.supports(fileExtension, mimeType))
                  .findFirst();

         if (parser.isPresent()) {
            log.debug("Pronađen parser: {} za fajl: {}",
                     parser.get().getClass().getSimpleName(), fileName);
         } else {
            log.warn("Nema podržanog parsera za fajl: {} (ekstenzija: {}, MIME: {})",
                     fileName, fileExtension, mimeType);
         }

         return parser;

      } catch (IOException e) {
         log.error("Greška pri određivanju tipa fajla: {}", filePath, e);
         return Optional.empty();
      }
   }

   /**
    * Vraća listu svih podržanih ekstenzija
    */
   public List<String> getSupportedExtensions() {
      Set<String> extensions = new HashSet<>();

      // Test podrške za uobičajene ekstenzije
      String[] commonExtensions = {"pdf", "docx", "txt", "log", "md", "csv"};
      String[] mimeTypes = {
               "application/pdf",
               "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
               "text/plain"
      };

      for (String ext : commonExtensions) {
         for (DocumentParser parser : parsers) {
            if (parser.supports(ext, null)) {
               extensions.add(ext);
               break;
            }
         }
      }

      return new ArrayList<>(extensions);
   }

   private String getFileExtension(String fileName) {
      int lastDot = fileName.lastIndexOf('.');
      return (lastDot == -1) ? "" : fileName.substring(lastDot + 1).toLowerCase();
   }
}