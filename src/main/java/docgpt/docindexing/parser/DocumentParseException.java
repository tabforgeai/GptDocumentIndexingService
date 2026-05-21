package docgpt.docindexing.parser;

/**
 * Custom exception za greške pri parsiranju dokumenata
 */
public class DocumentParseException extends Exception {
   public DocumentParseException(String message) {
      super(message);
   }

   public DocumentParseException(String message, Throwable cause) {
      super(message, cause);
   }
}