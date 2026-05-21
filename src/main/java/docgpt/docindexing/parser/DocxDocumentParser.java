package docgpt.docindexing.parser;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.poi.xwpf.extractor.XWPFWordExtractor;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parser za DOCX dokumente koristeći Apache POI
 */
public class DocxDocumentParser implements DocumentParser {
   private static final Logger log = LoggerFactory.getLogger(DocxDocumentParser.class);

   @Override
   public boolean supports(String fileExtension, String mimeType) {
      return "docx".equalsIgnoreCase(fileExtension) ||
               "application/vnd.openxmlformats-officedocument.wordprocessingml.document".equalsIgnoreCase(mimeType);
   }

   @Override
   public String parseContent(Path filePath) throws DocumentParseException {
      log.debug("Parsiram DOCX fajl: {}", filePath);

      try (XWPFDocument doc = new XWPFDocument(Files.newInputStream(filePath));
               XWPFWordExtractor extractor = new XWPFWordExtractor(doc)) {

         String content = extractor.getText();
         log.debug("DOCX parsiran uspešno: {} karaktera", content.length());

         return content.trim();

      } catch (IOException e) {
         throw new DocumentParseException("Greška pri parsiranju DOCX fajla: " + filePath, e);
      } catch (Exception e) {
         throw new DocumentParseException("Neočekivana greška pri parsiranju DOCX fajla: " + filePath, e);
      }
   }

   @Override
   public int getPriority() {
      return 10; // Visok prioritet za DOCX
   }
}