package com.example.steps;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.utils.Constants;
import com.example.utils.Stemmer;

/**
 * Step 4: Compute Similarities - SCALABLE VERSION
 * 
 * Strategy: "Target-Driven Filtering"
 * =====================================
 * 1. Load small test set in Mapper setup (To-Do List)
 * 2. Generate candidate paths for each test predicate
 * 3. Stream through MASSIVE corpus, discard 99% immediately
 * 4. Only send matching paths to Reducer
 * 5. Reducer computes similarity for each test pair
 * 
 * Memory Safety:
 * - TOP-K paths per predicate (default K=5)
 * - MAX features per path (default 50,000)
 * - Processes ONE test pair at a time in Reducer
 * 
 * Accuracy:
 * - Keeps TOP-K paths (not just 1) for better coverage
 * - Computes ALL pairwise similarities among K paths
 * - Returns MAX similarity (if ANY paths are similar, predicates are related)
 * 
 * Input:
 *   path<TAB>slot<TAB>word1:MI1,word2:MI2,...
 * 
 * Output:
 *   pred1<TAB>pred2<TAB>label<TAB>similarity
 */
public class Step4_ComputeSimilarity {

    // Configuration keys
    public static final String POSITIVE_PREDS_KEY = "dirt.positive.preds";
    public static final String NEGATIVE_PREDS_KEY = "dirt.negative.preds";
    public static final String MAX_PATHS_PER_PRED_KEY = "dirt.max.paths.per.predicate";
    public static final String MAX_FEATURES_PER_PATH_KEY = "dirt.max.features.per.path";

    // Default limits (can be overridden via configuration)
    private static final int DEFAULT_MAX_PATHS_PER_PRED = 5;
    private static final int DEFAULT_MAX_FEATURES_PER_PATH = 50000;

    // Subject relations for candidate path generation
    private static final String[] SUBJECT_RELS = {
        "nsubj", "nsubjpass", "csubj", "csubjpass", "agent"
    };
    
    // Object relations for candidate path generation
    private static final String[] OBJECT_RELS = {
        "dobj", "iobj", "pobj",
        "prep_to", "prep_for", "prep_from", "prep_in", "prep_with", "prep_of",
        "prep_into", "prep_by", "prep_as", "prep_against", "prep_during",
        "prep_after", "prep_through", "prep_on", "prep_at", "prep_about",
        "prep_over", "prep_under", "prep_between", "prep_among", "prep_within"
    };

    // =========================================================================
    // TEST PAIR CLASS
    // =========================================================================
    
    static class TestPair {
        int id;
        String pred1;
        String pred2;
        String label;
        boolean reversed1;  // Is pred1 "Y verb X" format?
        boolean reversed2;  // Is pred2 "Y verb X" format?
        Set<String> candidatePaths1;
        Set<String> candidatePaths2;

        TestPair(int id, String pred1, String pred2, String label) {
            this.id = id;
            this.pred1 = pred1;
            this.pred2 = pred2;
            this.label = label;
            
            // Parse predicates
            PredicateInfo info1 = parsePredicate(pred1);
            PredicateInfo info2 = parsePredicate(pred2);
            
            this.reversed1 = info1.reversed;
            this.reversed2 = info2.reversed;
            this.candidatePaths1 = info1.candidatePaths;
            this.candidatePaths2 = info2.candidatePaths;
        }
    }

    static class PredicateInfo {
        boolean reversed;
        Set<String> candidatePaths;
        
        PredicateInfo(boolean reversed, Set<String> paths) {
            this.reversed = reversed;
            this.candidatePaths = paths;
        }
    }

    /**
     * Parse predicate and generate candidate paths.
     * Always generates paths in verb:subjRel:objRel format (matching Step1).
     */
    private static PredicateInfo parsePredicate(String predicate) {
        Set<String> candidates = new HashSet<>();
        boolean reversed = false;
        
        String[] tokens = predicate.split("\\s+");
        if (tokens.length < 3) {
            return new PredicateInfo(false, candidates);
        }

        String verb = null;
        String prep = null;

        if (tokens[0].equals("X")) {
            verb = tokens[1].toLowerCase();
            if (tokens.length > 3 && !tokens[2].equals("Y")) {
                prep = tokens[2].toLowerCase();
            }
        } else if (tokens[0].equals("Y")) {
            verb = tokens[1].toLowerCase();
            reversed = true;
            if (tokens.length > 3 && !tokens[2].equals("X")) {
                prep = tokens[2].toLowerCase();
            }
        }

        if (verb == null) {
            return new PredicateInfo(false, candidates);
        }

        String stemmedVerb = Stemmer.stemWord(verb);
        if (stemmedVerb == null || stemmedVerb.isEmpty()) {
            return new PredicateInfo(false, candidates);
        }

        // Generate all candidate paths in verb:subjRel:objRel format
        for (String subjRel : SUBJECT_RELS) {
            for (String objRel : OBJECT_RELS) {
                String path = stemmedVerb + Constants.COLON + subjRel + Constants.COLON + objRel;
                candidates.add(path);

                if (prep != null) {
                    String prepRel = "prep_" + prep;
                    path = stemmedVerb + Constants.COLON + subjRel + Constants.COLON + prepRel;
                    candidates.add(path);
                }
            }
        }

        return new PredicateInfo(reversed, candidates);
    }

    // =========================================================================
    // MAPPER: Target-Driven Filtering
    // =========================================================================
    
    public static class FilterMapper extends Mapper<LongWritable, Text, Text, Text> {

        // The "To-Do List" - loaded once in setup
        private List<TestPair> testPairs = new ArrayList<>();
        
        // Reverse index: path -> list of (pairId, predIndex, reversed)
        private Map<String, List<int[]>> pathToTargets = new HashMap<>();
        
        private Text outKey = new Text();
        private Text outValue = new Text();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();

            // Load the small test set (the "To-Do List")
            // Note: Get FileSystem from Path to support both HDFS and S3
            loadTestPairs(conf, new Path(conf.get(POSITIVE_PREDS_KEY)), "POSITIVE");
            loadTestPairs(conf, new Path(conf.get(NEGATIVE_PREDS_KEY)), "NEGATIVE");

            // Build reverse index: which test pairs need each path?
            for (TestPair pair : testPairs) {
                int rev1 = pair.reversed1 ? 1 : 0;
                int rev2 = pair.reversed2 ? 1 : 0;
                
                for (String path : pair.candidatePaths1) {
                    pathToTargets.computeIfAbsent(path, k -> new ArrayList<>())
                                .add(new int[]{pair.id, 0, rev1});  // predIndex=0
                }
                for (String path : pair.candidatePaths2) {
                    pathToTargets.computeIfAbsent(path, k -> new ArrayList<>())
                                .add(new int[]{pair.id, 1, rev2});  // predIndex=1
                }
            }

            context.getCounter("STEP4", "TEST_PAIRS_LOADED").increment(testPairs.size());
            context.getCounter("STEP4", "CANDIDATE_PATHS_TOTAL").increment(pathToTargets.size());
        }

        private void loadTestPairs(Configuration conf, Path path, String label) throws IOException {
            // Get FileSystem from Path - this supports both HDFS and S3!
            FileSystem fs = path.getFileSystem(conf);
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty()) continue;

                    String[] parts = line.split(Constants.TAB);
                    if (parts.length >= 2) {
                        testPairs.add(new TestPair(
                            testPairs.size(),
                            parts[0].trim(),
                            parts[1].trim(),
                            label
                        ));
                    }
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB, 3);
            if (parts.length < 3) {
                context.getCounter("STEP4", "INVALID_INPUT_LINE").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String features = parts[2];

            // THE FILTER: Is this path in our To-Do List?
            List<int[]> targets = pathToTargets.get(path);
            
            if (targets == null) {
                // NOT in To-Do List → DISCARD (this is 99% of data!)
                context.getCounter("STEP4", "PATHS_DISCARDED").increment(1);
                return;
            }

            // IN the To-Do List → emit to all test pairs that need it
            context.getCounter("STEP4", "PATHS_MATCHED").increment(1);

            for (int[] target : targets) {
                int pairId = target[0];
                int predIndex = target[1];
                int reversed = target[2];

                // Key: pairId (all data for one test pair goes to same reducer)
                outKey.set(String.valueOf(pairId));
                
                // Value: predIndex|reversed|path|slot|features
                outValue.set(predIndex + "|" + reversed + "|" + path + "|" + slot + "|" + features);
                
                context.write(outKey, outValue);
                context.getCounter("STEP4", "RECORDS_EMITTED").increment(1);
            }
        }
    }

    // =========================================================================
    // PARTITIONER: Ensure all data for one test pair goes to same reducer
    // =========================================================================
    
    public static class PairPartitioner extends Partitioner<Text, Text> {
        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            int pairId = Integer.parseInt(key.toString());
            return (pairId & Integer.MAX_VALUE) % numPartitions;
        }
    }

    // =========================================================================
    // REDUCER: Compute similarity for each test pair
    // =========================================================================
    
    public static class SimilarityReducer extends Reducer<Text, Text, Text, NullWritable> {

        private List<TestPair> testPairs = new ArrayList<>();
        private Set<Integer> processedPairs = new HashSet<>();
        private int maxPathsPerPred;
        private int maxFeaturesPerPath;

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();

            // Load test pairs (needed to output predicate names)
            // Note: Get FileSystem from Path to support both HDFS and S3
            loadTestPairs(conf, new Path(conf.get(POSITIVE_PREDS_KEY)), "POSITIVE");
            loadTestPairs(conf, new Path(conf.get(NEGATIVE_PREDS_KEY)), "NEGATIVE");

            // Load limits
            maxPathsPerPred = conf.getInt(MAX_PATHS_PER_PRED_KEY, DEFAULT_MAX_PATHS_PER_PRED);
            maxFeaturesPerPath = conf.getInt(MAX_FEATURES_PER_PATH_KEY, DEFAULT_MAX_FEATURES_PER_PATH);
        }

        private void loadTestPairs(Configuration conf, Path path, String label) throws IOException {
            // Get FileSystem from Path - this supports both HDFS and S3!
            FileSystem fs = path.getFileSystem(conf);
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty()) continue;

                    String[] parts = line.split(Constants.TAB);
                    if (parts.length >= 2) {
                        testPairs.add(new TestPair(
                            testPairs.size(),
                            parts[0].trim(),
                            parts[1].trim(),
                            label
                        ));
                    }
                }
            }
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            int pairId = Integer.parseInt(key.toString());
            
            if (pairId >= testPairs.size()) {
                context.getCounter("STEP4", "INVALID_PAIR_ID").increment(1);
                return;
            }

            processedPairs.add(pairId);
            TestPair pair = testPairs.get(pairId);

            // Collect features: predIndex -> path -> slot -> (word -> MI)
            // Structure: pathData[predIndex].get(path).get(slot) = {word: MI}
            Map<String, Map<String, Map<String, Double>>>[] pathData = new Map[2];
            pathData[0] = new HashMap<>();  // pred1 paths
            pathData[1] = new HashMap<>();  // pred2 paths
            
            // Track reversal per path
            Map<String, Boolean>[] pathReversed = new Map[2];
            pathReversed[0] = new HashMap<>();
            pathReversed[1] = new HashMap<>();
            
            // Track feature counts per path (for TOP-K selection)
            Map<String, Integer>[] pathFeatureCounts = new Map[2];
            pathFeatureCounts[0] = new HashMap<>();
            pathFeatureCounts[1] = new HashMap<>();

            // Parse all incoming values
            for (Text value : values) {
                String[] parts = value.toString().split("\\|", 5);
                if (parts.length < 5) continue;

                int predIndex;
                int reversed;
                try {
                    predIndex = Integer.parseInt(parts[0]);
                    reversed = Integer.parseInt(parts[1]);
                } catch (NumberFormatException e) {
                    continue;
                }

                String path = parts[2];
                String slot = parts[3];
                String featuresStr = parts[4];

                if (predIndex < 0 || predIndex > 1) continue;

                // Store reversal flag
                pathReversed[predIndex].put(path, reversed == 1);

                // Initialize path structure if needed
                pathData[predIndex].computeIfAbsent(path, k -> new HashMap<>());
                Map<String, Double> slotFeatures = pathData[predIndex].get(path)
                    .computeIfAbsent(slot, k -> new HashMap<>());

                // Parse and store features
                int featureCount = 0;
                for (String feature : featuresStr.split(Constants.COMMA)) {
                    if (feature.isEmpty()) continue;
                    
                    int colonIdx = feature.lastIndexOf(':');
                    if (colonIdx > 0 && colonIdx < feature.length() - 1) {
                        String word = feature.substring(0, colonIdx);
                        try {
                            double mi = Double.parseDouble(feature.substring(colonIdx + 1));
                            slotFeatures.merge(word, mi, Math::max);
                            featureCount++;
                            
                            // Safety limit per path
                            if (slotFeatures.size() >= maxFeaturesPerPath) {
                                context.getCounter("STEP4", "FEATURES_TRUNCATED").increment(1);
                                break;
                            }
                        } catch (NumberFormatException e) {
                            // Skip invalid
                        }
                    }
                }

                // Update feature count for this path
                pathFeatureCounts[predIndex].merge(path, featureCount, Integer::sum);
            }

            // Apply TOP-K filtering for each predicate
            for (int i = 0; i < 2; i++) {
                if (pathData[i].size() > maxPathsPerPred) {
                    pathData[i] = keepTopKPaths(pathData[i], pathFeatureCounts[i], maxPathsPerPred);
                    context.getCounter("STEP4", "PATHS_TRUNCATED_TO_TOP_K").increment(1);
                }
            }

            // Compute MAX pairwise similarity
            double maxSimilarity = 0.0;

            for (String path1 : pathData[0].keySet()) {
                for (String path2 : pathData[1].keySet()) {
                    boolean rev1 = pathReversed[0].getOrDefault(path1, false);
                    boolean rev2 = pathReversed[1].getOrDefault(path2, false);

                    double sim = computePathSimilarity(
                        pathData[0].get(path1), rev1,
                        pathData[1].get(path2), rev2
                    );

                    if (sim > maxSimilarity) {
                        maxSimilarity = sim;
                    }
                }
            }

            // Output result
            String output = pair.pred1 + Constants.TAB + pair.pred2 + Constants.TAB +
                           pair.label + Constants.TAB + String.format("%.6f", maxSimilarity);
            context.write(new Text(output), NullWritable.get());

            if (maxSimilarity > 0) {
                context.getCounter("STEP4", "PAIRS_WITH_SIMILARITY").increment(1);
            } else {
                context.getCounter("STEP4", "PAIRS_ZERO_SIMILARITY").increment(1);
            }
        }

        /**
         * Keep only TOP-K paths by feature count
         */
        private Map<String, Map<String, Map<String, Double>>> keepTopKPaths(
                Map<String, Map<String, Map<String, Double>>> pathData,
                Map<String, Integer> featureCounts,
                int k) {
            
            // Sort paths by feature count (descending)
            List<String> sortedPaths = new ArrayList<>(pathData.keySet());
            sortedPaths.sort((a, b) -> 
                featureCounts.getOrDefault(b, 0) - featureCounts.getOrDefault(a, 0));

            // Keep only top K
            Map<String, Map<String, Map<String, Double>>> result = new HashMap<>();
            for (int i = 0; i < Math.min(k, sortedPaths.size()); i++) {
                String path = sortedPaths.get(i);
                result.put(path, pathData.get(path));
            }

            return result;
        }

        /**
         * Compute similarity between two paths using DIRT formula.
         * Handles slot swapping for reversed predicates.
         */
        private double computePathSimilarity(
                Map<String, Map<String, Double>> path1Features, boolean rev1,
                Map<String, Map<String, Double>> path2Features, boolean rev2) {

            if (path1Features == null || path2Features == null ||
                path1Features.isEmpty() || path2Features.isEmpty()) {
                return 0.0;
            }

            // Get slots (apply reversal if needed)
            Map<String, Double> slotX1 = path1Features.get(Constants.SLOT_X);
            Map<String, Double> slotY1 = path1Features.get(Constants.SLOT_Y);
            Map<String, Double> slotX2 = path2Features.get(Constants.SLOT_X);
            Map<String, Double> slotY2 = path2Features.get(Constants.SLOT_Y);

            // Swap slots for reversed predicates
            if (rev1) {
                Map<String, Double> temp = slotX1;
                slotX1 = slotY1;
                slotY1 = temp;
            }
            if (rev2) {
                Map<String, Double> temp = slotX2;
                slotX2 = slotY2;
                slotY2 = temp;
            }

            // Compute slot similarities
            double simX = computeSlotSimilarity(slotX1, slotX2);
            double simY = computeSlotSimilarity(slotY1, slotY2);

            // Geometric mean (DIRT formula)
            if (simX > 0 && simY > 0) {
                return Math.sqrt(simX * simY);
            }
            return 0.0;
        }

        /**
         * Compute slot similarity using Lin's formula.
         * sim = sum(MI1 + MI2 for common words) / (sum(MI1) + sum(MI2))
         */
        private double computeSlotSimilarity(Map<String, Double> slot1, Map<String, Double> slot2) {
            if (slot1 == null || slot2 == null || slot1.isEmpty() || slot2.isEmpty()) {
                return 0.0;
            }

            double sumCommon = 0.0;
            double sum1 = 0.0;
            double sum2 = 0.0;

            for (Map.Entry<String, Double> entry : slot1.entrySet()) {
                double mi1 = entry.getValue();
                sum1 += mi1;

                Double mi2 = slot2.get(entry.getKey());
                if (mi2 != null) {
                    sumCommon += (mi1 + mi2);
                }
            }

            for (double mi : slot2.values()) {
                sum2 += mi;
            }

            double denominator = sum1 + sum2;
            return (denominator > 0) ? sumCommon / denominator : 0.0;
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            int numReducers = context.getNumReduceTasks();
            
            if (numReducers == 1) {
                // Single reducer: output ALL unprocessed pairs (no partitioning needed)
                for (int i = 0; i < testPairs.size(); i++) {
                    if (!processedPairs.contains(i)) {
                        TestPair pair = testPairs.get(i);
                        String output = pair.pred1 + Constants.TAB + pair.pred2 + Constants.TAB +
                                       pair.label + Constants.TAB + "0.000000";
                        context.write(new Text(output), NullWritable.get());
                        context.getCounter("STEP4", "PAIRS_NO_MATCHING_PATHS").increment(1);
                    }
                }
            } else {
                // Multiple reducers: only output pairs that BELONG to this reducer
                int taskId = context.getTaskAttemptID().getTaskID().getId();
                
                for (int i = 0; i < testPairs.size(); i++) {
                    // Check if this pair belongs to this reducer (same logic as partitioner)
                    int pairPartition = (i & Integer.MAX_VALUE) % numReducers;
                    
                    if (pairPartition == taskId && !processedPairs.contains(i)) {
                        TestPair pair = testPairs.get(i);
                        String output = pair.pred1 + Constants.TAB + pair.pred2 + Constants.TAB +
                                       pair.label + Constants.TAB + "0.000000";
                        context.write(new Text(output), NullWritable.get());
                        context.getCounter("STEP4", "PAIRS_NO_MATCHING_PATHS").increment(1);
                    }
                }
            }
        }
    }
    
    public static Job createJob(Configuration conf, String input, String output,
                                 String positivePreds, String negativePreds) throws Exception {

        conf.set(POSITIVE_PREDS_KEY, positivePreds);
        conf.set(NEGATIVE_PREDS_KEY, negativePreds);
        
        // Set default limits (can be overridden before calling createJob)
        if (conf.get(MAX_PATHS_PER_PRED_KEY) == null) {
            conf.setInt(MAX_PATHS_PER_PRED_KEY, DEFAULT_MAX_PATHS_PER_PRED);
        }
        if (conf.get(MAX_FEATURES_PER_PATH_KEY) == null) {
            conf.setInt(MAX_FEATURES_PER_PATH_KEY, DEFAULT_MAX_FEATURES_PER_PATH);
        }

        Job job = Job.getInstance(conf, "DIRT Step 4 - Compute Similarity (Scalable)");

        job.setJarByClass(Step4_ComputeSimilarity.class);

        job.setMapperClass(FilterMapper.class);
        job.setReducerClass(SimilarityReducer.class);

        job.setPartitionerClass(PairPartitioner.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job;
    }
}
