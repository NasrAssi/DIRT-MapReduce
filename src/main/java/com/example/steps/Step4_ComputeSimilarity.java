package com.example.steps;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import com.example.utils.Constants;
import com.example.utils.Stemmer;

/**
 * Step 4: Compute Similarity Between Path Pairs
 * 
 * Similarity Formula (from DIRT paper):
 *   sim(p1, p2) = sqrt( sim(SlotX1, SlotX2) * sim(SlotY1, SlotY2) )
 * 
 * Slot Similarity:
 *   sim(slot1, slot2) = sum(mi1 + mi2 for common words) / (sum(mi1) + sum(mi2))
 * 
 * Input:  Feature vectors from Step3 (path<TAB>slot<TAB>word1:mi1,word2:mi2,...)
 * Cache:  Test set files (positive-preds.txt, negative-preds.txt)
 * Output: Similarity scores (path1<TAB>path2<TAB>label<TAB>similarity)
 */
public class Step4_ComputeSimilarity {

    // Subject relations used in dependency parsing
    private static final String[] SUBJ_RELATIONS = {"nsubj", "nsubjpass", "csubj", "csubjpass"};
    
    // Object relations used in dependency parsing
    private static final String[] OBJ_RELATIONS = {"dobj", "iobj", "pobj", "prep_pobj", "prep_pcomp"};

    /**
     * Convert predicate to ALL possible path formats
     * Returns a Set of possible paths to match against
     * 
     * Examples:
     *   "X solve Y"     → {solv:nsubj:dobj, solv:nsubjpass:dobj, solv:dobj:nsubj, ...}
     *   "X die of Y"    → {die:nsubj:prep_pobj, die:nsubjpass:prep_pobj, ...}
     *   "X cause by Y"  → {caus:nsubjpass:prep_pobj, caus:nsubj:prep_pobj, ...}
     */
    private static Set<String> convertPredicateToPathCandidates(String predicate) {
        Set<String> candidates = new HashSet<>();
        
        if (predicate == null || predicate.isEmpty()) {
            return candidates;
        }
        
        String[] words = predicate.split("\\s+");
        if (words.length < 3) {
            return candidates;
        }
        
        // words[0] = "X" or "Y"
        // words[1] = verb
        // words[2] = prep OR "Y"/"X"
        // words[3] = "Y"/"X" (if prep exists)
        
        String verb = Stemmer.stemWord(words[1].toLowerCase());
        
        if (verb == null || verb.isEmpty()) {
            return candidates;
        }
        
        if (words.length == 3) {
            // Simple: "X verb Y" - try all combinations of subject + object relations
            for (String subj : SUBJ_RELATIONS) {
                for (String obj : OBJ_RELATIONS) {
                    candidates.add(verb + ":" + subj + ":" + obj);
                    candidates.add(verb + ":" + obj + ":" + subj);  // Reversed slots
                }
            }
            // Also try same relation on both slots (e.g., dobj:dobj)
            for (String rel : OBJ_RELATIONS) {
                candidates.add(verb + ":" + rel + ":" + rel);
            }
            for (String rel : SUBJ_RELATIONS) {
                candidates.add(verb + ":" + rel + ":" + rel);
            }
        } else if (words.length >= 4) {
            // With preposition: "X verb prep Y"
            // Try all combinations with prep_pobj and prep_pcomp
            for (String subj : SUBJ_RELATIONS) {
                candidates.add(verb + ":" + subj + ":prep_pobj");
                candidates.add(verb + ":" + subj + ":prep_pcomp");
                candidates.add(verb + ":prep_pobj:" + subj);
                candidates.add(verb + ":prep_pcomp:" + subj);
            }
            for (String obj : OBJ_RELATIONS) {
                candidates.add(verb + ":" + obj + ":prep_pobj");
                candidates.add(verb + ":" + obj + ":prep_pcomp");
                candidates.add(verb + ":prep_pobj:" + obj);
                candidates.add(verb + ":prep_pcomp:" + obj);
            }
            // Also prep_pobj:prep_pobj
            candidates.add(verb + ":prep_pobj:prep_pobj");
            candidates.add(verb + ":prep_pcomp:prep_pcomp");
            candidates.add(verb + ":prep_pobj:prep_pcomp");
            candidates.add(verb + ":prep_pcomp:prep_pobj");
        }
        
        return candidates;
    }

    // ==================== MAPPER ====================
    
    public static class SimilarityMapper extends Mapper<LongWritable, Text, Text, Text> {
        
        private Set<String> testPaths;  // All candidate paths from test set
        
        private Text outputKey = new Text();
        private Text outputValue = new Text();
        
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            super.setup(context);
            
            testPaths = new HashSet<>();
            
            // Get cached files (positive-preds.txt and negative-preds.txt)
            URI[] cacheFiles = context.getCacheFiles();
            
            if (cacheFiles == null || cacheFiles.length < 2) {
                throw new IOException("Missing cache files! Expected positive-preds.txt and negative-preds.txt");
            }
            
            // Load paths from both test files
            for (URI cacheFile : cacheFiles) {
                String fileName = new Path(cacheFile.getPath()).getName();
                loadTestPaths(fileName);
            }
            
            context.getCounter("DIRT_STEP4", "UNIQUE_TEST_PATH_CANDIDATES").increment(testPaths.size());
        }
        
        /**
         * Load unique path candidates from test set file
         * Format: X verb1 prep? Y<TAB>X verb2 prep? Y
         */
        private void loadTestPaths(String fileName) throws IOException {
            BufferedReader reader = new BufferedReader(new FileReader(fileName));
            String line;
            
            while ((line = reader.readLine()) != null) {
                if (line.trim().isEmpty()) continue;
                
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2) {
                    // Add ALL candidate paths for both predicates
                    testPaths.addAll(convertPredicateToPathCandidates(parts[0].trim()));
                    testPaths.addAll(convertPredicateToPathCandidates(parts[1].trim()));
                }
            }
            
            reader.close();
        }
        
        @Override
        public void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            
            String line = value.toString();
            if (line == null || line.isEmpty()) {
                return;
            }
            
            try {
                // Input format: path<TAB>slot<TAB>word1:mi1,word2:mi2,...
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 3) {
                    context.getCounter("DIRT_STEP4", "INVALID_LINES").increment(1);
                    return;
                }
                
                String path = parts[0];
                String slot = parts[1];
                String features = parts[2];
                
                // Only emit if this path matches any test candidate
                if (testPaths.contains(path)) {
                    // Emit: (path) → (slot<TAB>features)
                    outputKey.set(path);
                    outputValue.set(slot + Constants.TAB + features);
                    context.write(outputKey, outputValue);
                    
                    context.getCounter("DIRT_STEP4", "PATHS_MATCHED").increment(1);
                } else {
                    context.getCounter("DIRT_STEP4", "PATHS_SKIPPED").increment(1);
                }
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP4", "PARSE_ERRORS").increment(1);
            }
        }
    }
    
    // ==================== REDUCER ====================
    
    public static class SimilarityReducer extends Reducer<Text, Text, Text, Text> {
        
        // pathFeatures[path][slot][word] = mi_value
        private Map<String, Map<String, Map<String, Double>>> pathFeatures;
        
        // Test pairs with candidate sets
        private List<TestPair> testPairs;
        
        private Text outputKey = new Text();
        private Text outputValue = new Text();
        
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            super.setup(context);
            
            pathFeatures = new HashMap<>();
            testPairs = new ArrayList<>();
            
            // Load test pairs from distributed cache
            URI[] cacheFiles = context.getCacheFiles();
            
            for (URI cacheFile : cacheFiles) {
                String fileName = new Path(cacheFile.getPath()).getName();
                boolean isPositive = fileName.contains("positive");
                loadTestPairs(fileName, isPositive);
            }
            
            context.getCounter("DIRT_STEP4", "TOTAL_TEST_PAIRS").increment(testPairs.size());
        }
        
        /**
         * Load test pairs from file with candidate path sets
         */
        private void loadTestPairs(String fileName, boolean isPositive) throws IOException {
            BufferedReader reader = new BufferedReader(new FileReader(fileName));
            String line;
            
            while ((line = reader.readLine()) != null) {
                if (line.trim().isEmpty()) continue;
                
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2) {
                    Set<String> candidates1 = convertPredicateToPathCandidates(parts[0].trim());
                    Set<String> candidates2 = convertPredicateToPathCandidates(parts[1].trim());
                    
                    if (!candidates1.isEmpty() && !candidates2.isEmpty()) {
                        testPairs.add(new TestPair(
                            candidates1, candidates2, isPositive,
                            parts[0].trim(), parts[1].trim()
                        ));
                    }
                }
            }
            
            reader.close();
        }
        
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) 
                throws IOException, InterruptedException {
            
            String path = key.toString();
            
            // Initialize maps for this path
            if (!pathFeatures.containsKey(path)) {
                pathFeatures.put(path, new HashMap<>());
            }
            
            // Parse and store feature vectors
            for (Text value : values) {
                // Value format: slot<TAB>word1:mi1,word2:mi2,...
                String[] parts = value.toString().split(Constants.TAB);
                if (parts.length < 2) continue;
                
                String slot = parts[0];
                String features = parts[1];
                
                // Initialize slot map
                if (!pathFeatures.get(path).containsKey(slot)) {
                    pathFeatures.get(path).put(slot, new HashMap<>());
                }
                
                // Parse features
                String[] featurePairs = features.split(Constants.COMMA);
                for (String featurePair : featurePairs) {
                    String[] wordMi = featurePair.split(Constants.COLON);
                    if (wordMi.length >= 2) {
                        String word = wordMi[0];
                        try {
                            double mi = Double.parseDouble(wordMi[1]);
                            pathFeatures.get(path).get(slot).put(word, mi);
                        } catch (NumberFormatException e) {
                            // Skip invalid MI values
                        }
                    }
                }
            }
            
            context.getCounter("DIRT_STEP4", "PATHS_LOADED").increment(1);
        }
        
        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            
            context.getCounter("DIRT_STEP4", "TOTAL_PATHS_IN_MEMORY").increment(pathFeatures.size());
            
            // Compute similarity for each test pair
            for (TestPair pair : testPairs) {
                double maxSimilarity = 0.0;
                String bestPath1 = null;
                String bestPath2 = null;
                
                // Try all combinations of candidate paths
                for (String path1 : pair.pathCandidates1) {
                    if (!pathFeatures.containsKey(path1)) continue;
                    
                    for (String path2 : pair.pathCandidates2) {
                        if (!pathFeatures.containsKey(path2)) continue;
                        
                        double sim = computePathSimilarity(path1, path2);
                        if (sim > maxSimilarity) {
                            maxSimilarity = sim;
                            bestPath1 = path1;
                            bestPath2 = path2;
                        }
                    }
                }
                
                // Output format: originalPred1<TAB>originalPred2<TAB>label<TAB>similarity
                String label = pair.isPositive ? "POSITIVE" : "NEGATIVE";
                outputKey.set(pair.originalPred1 + Constants.TAB + pair.originalPred2);
                outputValue.set(label + Constants.TAB + String.format("%.6f", maxSimilarity));
                context.write(outputKey, outputValue);
                
                if (maxSimilarity > 0) {
                    context.getCounter("DIRT_STEP4", "PAIRS_WITH_SIMILARITY").increment(1);
                } else {
                    context.getCounter("DIRT_STEP4", "PAIRS_ZERO_SIMILARITY").increment(1);
                }
            }
            
            context.getCounter("DIRT_STEP4", "TOTAL_PAIRS_COMPUTED").increment(testPairs.size());
        }
        
        /**
         * Compute similarity between two paths
         * sim(p1, p2) = sqrt( sim(SlotX1, SlotX2) * sim(SlotY1, SlotY2) )
         */
        private double computePathSimilarity(String path1, String path2) {
            
            // Get feature vectors for both paths
            Map<String, Map<String, Double>> features1 = pathFeatures.get(path1);
            Map<String, Map<String, Double>> features2 = pathFeatures.get(path2);
            
            // If either path has no features, similarity is 0
            if (features1 == null || features2 == null) {
                return 0.0;
            }
            
            // Compute SlotX similarity
            Map<String, Double> slotX1 = features1.get(Constants.SLOT_X);
            Map<String, Double> slotX2 = features2.get(Constants.SLOT_X);
            double simSlotX = computeSlotSimilarity(slotX1, slotX2);
            
            // Compute SlotY similarity
            Map<String, Double> slotY1 = features1.get(Constants.SLOT_Y);
            Map<String, Double> slotY2 = features2.get(Constants.SLOT_Y);
            double simSlotY = computeSlotSimilarity(slotY1, slotY2);
            
            // Path similarity = geometric mean of slot similarities
            if (simSlotX <= 0 || simSlotY <= 0) {
                return 0.0;
            }
            
            return Math.sqrt(simSlotX * simSlotY);
        }
        
        /**
         * Compute similarity between two slots using equation (2) from DIRT paper
         * 
         * sim(slot1, slot2) = sum(mi1 + mi2 for common words) / (sum(mi1) + sum(mi2))
         */
        private double computeSlotSimilarity(Map<String, Double> features1, Map<String, Double> features2) {
            
            if (features1 == null || features2 == null) {
                return 0.0;
            }
            
            if (features1.isEmpty() || features2.isEmpty()) {
                return 0.0;
            }
            
            // Find common words and compute numerator
            double numerator = 0.0;
            Set<String> commonWords = new HashSet<>(features1.keySet());
            commonWords.retainAll(features2.keySet());
            
            for (String word : commonWords) {
                double mi1 = features1.get(word);
                double mi2 = features2.get(word);
                
                // Only add positive MI values (as per DIRT paper)
                if (mi1 > 0 && mi2 > 0) {
                    numerator += (mi1 + mi2);
                }
            }
            
            // Compute denominator (sum of all positive MI values)
            double sum1 = 0.0;
            for (double mi : features1.values()) {
                if (mi > 0) sum1 += mi;
            }
            
            double sum2 = 0.0;
            for (double mi : features2.values()) {
                if (mi > 0) sum2 += mi;
            }
            
            double denominator = sum1 + sum2;
            
            if (denominator == 0) {
                return 0.0;
            }
            
            return numerator / denominator;
        }
        
        /**
         * Inner class to hold test pair information with candidate path sets
         */
        private static class TestPair {
            Set<String> pathCandidates1;
            Set<String> pathCandidates2;
            boolean isPositive;
            String originalPred1;
            String originalPred2;
            
            TestPair(Set<String> cands1, Set<String> cands2, boolean isPositive, String orig1, String orig2) {
                this.pathCandidates1 = cands1;
                this.pathCandidates2 = cands2;
                this.isPositive = isPositive;
                this.originalPred1 = orig1;
                this.originalPred2 = orig2;
            }
        }
    }
}