package docgpt.docindexing.parser;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parser za obične tekstualne fajlove
 */
public class TextDocumentParser implements DocumentParser {
   private static final Logger log = LoggerFactory.getLogger(TextDocumentParser.class);

   @Override
   public boolean supports(String fileExtension, String mimeType) {
      return "txt".equalsIgnoreCase(fileExtension) ||
               "text/plain".equalsIgnoreCase(mimeType) ||
               "log".equalsIgnoreCase(fileExtension) ||
               "md".equalsIgnoreCase(fileExtension) || // Markdown
               "csv".equalsIgnoreCase(fileExtension);  // CSV fajlovi
   }

   @Override
   public String parseContent(Path filePath) throws DocumentParseException {
      log.debug("Parsiram tekstualni fajl: {}", filePath);

      try {
         String content = Files.readString(filePath, StandardCharsets.UTF_8);
         log.debug("Tekstualni fajl pročitan uspešno: {} karaktera", content.length());

         return content.trim();

      } catch (IOException e) {
         throw new DocumentParseException("Greška pri čitanju tekstualnog fajla: " + filePath, e);
      }
   }

   @Override
   public int getPriority() {
      return 5; // Srednji prioritet
   }
}