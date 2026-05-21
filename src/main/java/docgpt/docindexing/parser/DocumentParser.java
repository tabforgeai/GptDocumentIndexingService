package docgpt.docindexing.parser;


import java.nio.file.Path;

/**
 * Interface za parsiranje različitih tipova dokumenata
 */
public interface DocumentParser {

   /**
    * Proverava da li parser podržava datu ekstenziju/MIME type
    */
   boolean supports(String fileExtension, String mimeType);

   /**
    * Parsira dokument i vraća čist tekstualni sadržaj
    */
   String parseContent(Path filePath) throws DocumentParseException;

   /**
    * Vraća prioritet parsiranja (viši = prvi izbor)
    */
   default int getPriority() {
      return 1;
   }
}