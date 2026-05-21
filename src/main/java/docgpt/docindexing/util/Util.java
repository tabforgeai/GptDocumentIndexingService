package docgpt.docindexing.util;

import java.io.PrintWriter;
import java.io.StringWriter;

public class Util {


   public static String getStackTraceStr(Throwable ex) {
      StringWriter sw = new StringWriter();
      PrintWriter pw = new PrintWriter(sw);
      ex.printStackTrace(pw);
      String result = sw.toString();
      pw.close();
      return result;
   }
}
