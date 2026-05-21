package docgpt.docindexing.parser;


import java.io.IOException;
import java.nio.file.Path;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parser za PDF dokumente koristeći Apache PDFBox
 */
public class PdfDocumentParser implements DocumentParser {
   private static final Logger log = LoggerFactory.getLogger(PdfDocumentParser.class);

   @Override
   public boolean supports(String fileExtension, String mimeType) {
      return "pdf".equalsIgnoreCase(fileExtension) ||
               "application/pdf".equalsIgnoreCase(mimeType);
   }

   @Override
   public String parseContent(Path filePath) throws DocumentParseException {
      log.debug("Parsiram PDF fajl: {}", filePath);

      try (PDDocument document = PDDocument.load(filePath.toFile())) {
         if (document.isEncrypted()) {
            throw new DocumentParseException("PDF fajl je šifrovan: " + filePath);
         }

         PDFTextStripper stripper = new PDFTextStripper();
         stripper.setSortByPosition(true); // Bolja obrada kolona
         stripper.setWordSeparator(" "); // Razmak između reči

         String content = stripper.getText(document);
         log.debug("PDF parsiran uspešno: {} strana, {} karaktera",
                  document.getNumberOfPages(), content.length());

         return content.trim();

      } catch (IOException e) {
         throw new DocumentParseException("Greška pri parsiranju PDF fajla: " + filePath, e);
      }
   }

   @Override
   public int getPriority() {
      return 10; // Visok prioritet za PDF
   }
}