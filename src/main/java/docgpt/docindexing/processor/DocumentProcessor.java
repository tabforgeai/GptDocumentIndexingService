package docgpt.docindexing.processor;



import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.document.splitter.DocumentByParagraphSplitter;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.embedding.onnx.allminilml6v2.AllMiniLmL6V2EmbeddingModel;
import dev.langchain4j.store.embedding.EmbeddingStore;
//import dev.langchain4j.store.embedding.milvus.MilvusEmbeddingStore;
import dev.langchain4j.store.embedding.milvus.MilvusEmbeddingStore;
import io.milvus.client.MilvusClient;
import io.milvus.grpc.MutationResult;
import io.milvus.param.R;
import io.milvus.param.dml.InsertParam;

/**
 * Glavna klasa za procesiranje dokumenata koristeći LangChain4J
 * Obavlja: text splitting, embedding generation i čuvanje u Milvus
 */
public class DocumentProcessor {
   private static final Logger log = LoggerFactory.getLogger(DocumentProcessor.class);

   private final EmbeddingModel embeddingModel;
   private final EmbeddingStore<TextSegment> embeddingStore;
   private final DocumentByParagraphSplitter textSplitter;

   // Konfiguracija - mogu se prilagoditi po potrebi
   private static final int MAX_SEGMENT_SIZE = 1000; // maksimalna dužina segmenta u karakterima
   private static final int SEGMENT_OVERLAP = 100;   // preklapanje između segmenata
   private final String collectionName;
   private final MilvusClient milvusClient;

   public DocumentProcessor(String milvusHost, int milvusPort, String collectionName, MilvusClient milvusClient) {
      log.info("Inicijalizacija DocumentProcessor-a...");
      this.collectionName = collectionName;
      this.milvusClient = milvusClient;

      try {
         // 1. INICIJALIZACIJA EMBEDDING MODELA - lokalni ONNX model
         // AllMiniLmL6V2 je lightweight model sa 384 dimenzija, dobar za opštu upotrebu
         this.embeddingModel = new AllMiniLmL6V2EmbeddingModel();
         log.info("Embedding model initialized: AllMiniLmL6V2 (384 dimensions)");

         // 2. INICIJALIZACIJA MILVUS STORAGE
         // Koristi istu kolekciju koju smo ranije kreirali u DocumentIndexingService
         this.embeddingStore = MilvusEmbeddingStore.builder()
                  .host(milvusHost)
                  .port(milvusPort)
                  .collectionName(collectionName)
                  .dimension(384) // AllMiniLmL6V2 ima 384 dimenzije :cite[1]
                  .build();
         log.info("Milvus embedding store initialized: {}:{}", milvusHost, milvusPort);

         // 3. INICIJALIZACIJA TEXT SPLITTERA
         // DocumentByParagraphSplitter pametno deli tekst na paragrafe
         // čuvajući semantički smisao bolje nego običan recursive splitter
         this.textSplitter = new DocumentByParagraphSplitter(MAX_SEGMENT_SIZE, SEGMENT_OVERLAP);
         log.info("✅ Text splitter inicijalizovan: max_size={}, overlap={}",
                  MAX_SEGMENT_SIZE, SEGMENT_OVERLAP);

         log.info("DocumentProcessor initialized and ready.");

      } catch (Exception e) {
         log.error("Error initializing DocumentProcessor", e);
         throw new RuntimeException("DocumentProcessor initialization failed", e);
      }
   }


   private static final int EMBEDDING_BATCH_SIZE = 64;
   private static final int MILVUS_INSERT_BATCH_SIZE = 200;

   /**
    * Glavna metoda za procesiranje dokumenta - izvodi ceo pipeline:
    * 1. Kreira Document objekat sa metapodacima
    * 2. Deli tekst na segmente
    * 3. Generiše embedding vektore
    * 4. Čuva u Milvus
    *
    * popziva se u DocumentIndexingService.processSingleFile()
    *
    * @param content Tekstualni sadržaj dokumenta
    * @param filePath Putanja do originalnog fajla
    * @param documentId Jedinstveni ID dokumenta
    */
   public void processDocument(String content, Path filePath, String documentId) {
      log.info("Processing document: {} (ID: {})",
               filePath.getFileName(), documentId);

      try {
         // KORAK 1: KREIRANJE DOKUMENTA SA METAPODACIMA
         Document document = Document.from(content, createMetadata(filePath, documentId));
         log.debug("   Document created: {} characters", content.length());

         // KORAK 2: TEXT SPLITTING - DELJENJE NA SEGMENTE
         List<TextSegment> segments = textSplitter.split(document);
         log.info("   Document split into {} segments", segments.size());

         if (segments.isEmpty()) {
            log.warn("   No segments to process - document may be too short");
            return;
         }

         // KORAK 3: EMBEDDING GENERATION - TEKST U VEKTORE
         List<Embedding> embeddings = embeddingModel.embedAll(segments).content();
         log.info("   Embeddings generated for {} segments", embeddings.size());

         // KORAK 4: ČUVANJE U MILVUS - KORISTIMO RUČNI INSERT
         // ⭐⭐⭐ KLJUČNA PROMENA: Ručno insertujemo sa svim poljima ⭐⭐⭐
         int savedCount = 0;
         // Embedding i insert u malim batch-ovima
         for (int i = 0; i < segments.size(); i += EMBEDDING_BATCH_SIZE) {
            int end = Math.min(i + EMBEDDING_BATCH_SIZE, segments.size());
            List<TextSegment> batchSeg = segments.subList(i, end);

            // embeddingModel treba da podržava batch embedAll; ako ne, fallback na pojedinačno
            List<Embedding> batchEmbeddings = embeddingModel.embedAll(batchSeg).content();

            // Prepare batch insert structures aggregated across segments
            List<String> ids = new ArrayList<>();
            List<String> documentIds = new ArrayList<>();
            List<String> documentNames = new ArrayList<>();
            List<String> filePaths = new ArrayList<>();
            List<String> contentTypes = new ArrayList<>();
            List<Integer> chunkIndices = new ArrayList<>();
            List<String> texts = new ArrayList<>();
            List<List<Float>> vectors = new ArrayList<>();
            List<Long> indexedAts = new ArrayList<>();

            for (int j = 0; j < batchSeg.size(); j++) {
               TextSegment seg = batchSeg.get(j);
               Embedding emb = batchEmbeddings.get(j);

               ids.add(UUID.randomUUID().toString());
               documentIds.add(documentId);
               documentNames.add(filePath.getFileName().toString());
               filePaths.add(filePath.toString());
               contentTypes.add(Files.probeContentType(filePath) != null ? Files.probeContentType(filePath) : "text/plain");
               chunkIndices.add(i + j);
               texts.add(seg.text());
               vectors.add(emb.vectorAsList());
               indexedAts.add(System.currentTimeMillis());
               savedCount++;
            }

            // Batch insert to Milvus
            addBatchToMilvus(ids, documentIds, documentNames, filePaths, contentTypes, chunkIndices, texts, vectors, indexedAts);

            // optional throttle a bit to avoid spamming Milvus
            if ((savedCount % MILVUS_INSERT_BATCH_SIZE) == 0) {
               Thread.sleep(10);
            }
         }

         log.info("   Saved {} segments to Milvus from document {}",
                  savedCount, filePath.getFileName());

         log.info("Document processed successfully: {} ({} segments)",
                  filePath.getFileName(), segments.size());

      } catch (Exception e) {
         log.error("Error processing document: {}", filePath, e);
         throw new RuntimeException("Document processing failed: " + filePath, e);
      }
   }

   private void addBatchToMilvus(
            List<String> ids,
            List<String> documentIds,
            List<String> documentNames,
            List<String> filePaths,
            List<String> contentTypes,
            List<Integer> chunkIndices,
            List<String> texts,
            List<List<Float>> vectors,
            List<Long> indexedAts) {

      try {
         // Build fields as column-wise lists
         List<InsertParam.Field> fields = new ArrayList<>();
         fields.add(new InsertParam.Field("id", ids));
         fields.add(new InsertParam.Field("document_id", documentIds));
         fields.add(new InsertParam.Field("document_name", documentNames));
         fields.add(new InsertParam.Field("file_path", filePaths));
         fields.add(new InsertParam.Field("content_type", contentTypes));
         fields.add(new InsertParam.Field("chunk_index", chunkIndices));
         fields.add(new InsertParam.Field("text", texts));
         fields.add(new InsertParam.Field("embedding_vector", vectors));
         fields.add(new InsertParam.Field("indexed_at", indexedAts));

         InsertParam insertParam = InsertParam.newBuilder()
                  .withCollectionName(collectionName)
                  .withFields(fields)
                  .build();

         R<MutationResult> response = milvusClient.insert(insertParam);

         if (response.getStatus() != R.Status.Success.getCode()) {
            log.error("Greška pri batch insertu u Milvus: {}", response.getMessage());
            throw new RuntimeException(response.getMessage());
         }
      } catch (Exception e) {
         log.error("Greška pri batch insertu u Milvus", e);
         throw new RuntimeException(e);
      }
   }


   /**
    * Kreira metadata za dokument - ovi podaci će biti sačuvani uz svaki segment
    * i omogućiće filtriranje pretrage po fajlu, tipu, itd.
    */
   private Metadata createMetadata(Path filePath, String documentId) {
      String fileName = filePath.getFileName().toString();
      String fileExtension = getFileExtension(fileName);

      Map<String, String> metadataMap = new HashMap<>();
      metadataMap.put("document_id", documentId);
      metadataMap.put("file_path", filePath.toString());
      metadataMap.put("file_name", fileName);
      metadataMap.put("file_extension", fileExtension);
      metadataMap.put("processed_at", String.valueOf(System.currentTimeMillis()));
      metadataMap.put("source", "document_indexing_service");

      // ✅ ISPRAVNA VERZIJA - koristi from sa Map
      return Metadata.from(metadataMap);
   }

   private String getFileExtension(String fileName) {
      int lastDot = fileName.lastIndexOf('.');
      return (lastDot == -1) ? "" : fileName.substring(lastDot + 1).toLowerCase();
   }

   /**
    * Čisti resurse - posebno važno za embedding model koji može držati
    * velike količine memorije
    */
   public void close() {
      try {
         if (embeddingModel instanceof AutoCloseable) {
            ((AutoCloseable) embeddingModel).close();
            log.info("Embedding model closed");
         }
         log.info("DocumentProcessor resources released");
      } catch (Exception e) {
         log.error("Error closing DocumentProcessor resources", e);
      }
   }
}