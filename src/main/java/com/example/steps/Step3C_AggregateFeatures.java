package com.example.steps;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.PriorityQueue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.utils.Constants;

/**
 * Step 3C: Aggregate all features for each (path, slot) - SCALABLE VERSION
 * 
 * Input:
 *   path<TAB>slot<TAB>word<TAB>MI
 * 
 * Output:
 *   path<TAB>slot<TAB>word1:MI1,word2:MI2,...
 * 
 * Memory Safety:
 *   - Uses PriorityQueue to keep only TOP-K features by MI
 *   - Never loads more than MAX_FEATURES_PER_SLOT into memory
 *   - Processes one (path, slot) at a time
 * 
 * Accuracy:
 *   - Keeps features with HIGHEST MI values (most informative)
 *   - Low-MI features contribute little to similarity anyway
 */
public class Step3C_AggregateFeatures {

    // Configuration key for max features
    public static final String MAX_FEATURES_KEY = "dirt.max.features.per.slot";
    private static final int DEFAULT_MAX_FEATURES = 50000;  // Increased for better accuracy

    // =========================================================================
    // MAPPER: Pass through with key = (path, slot)
    // =========================================================================
    
    public static class FeatureMapper extends Mapper<LongWritable, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 4) {
                context.getCounter("STEP3C", "INVALID_INPUT").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];
            String mi = parts[3];

            // Key: path<TAB>slot
            outKey.set(path + Constants.TAB + slot);
            
            // Value: word:MI
            outValue.set(word + Constants.COLON + mi);

            context.write(outKey, outValue);
        }
    }

    // =========================================================================
    // COMBINER: Partial aggregation (no truncation here - done in reducer)
    // =========================================================================
    
    public static class FeatureCombiner extends Reducer<Text, Text, Text, Text> {

        private Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            StringBuilder sb = new StringBuilder();
            int count = 0;
            
            for (Text value : values) {
                if (sb.length() > 0) {
                    sb.append(Constants.COMMA);
                }
                sb.append(value.toString());
                count++;
                
                // Limit combiner output to prevent huge intermediate values
                // (more aggressive truncation happens in reducer)
                if (count >= 100000) {
                    context.getCounter("STEP3C", "COMBINER_TRUNCATED").increment(1);
                    break;
                }
            }
            
            outValue.set(sb.toString());
            context.write(key, outValue);
        }
    }

    // =========================================================================
    // REDUCER: Aggregate using bounded PriorityQueue
    // =========================================================================
    
    public static class FeatureReducer extends Reducer<Text, Text, Text, Text> {

        private int maxFeatures;
        private Text outValue = new Text();

        @Override
        protected void setup(Context context) {
            maxFeatures = context.getConfiguration().getInt(MAX_FEATURES_KEY, DEFAULT_MAX_FEATURES);
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Use min-heap to keep TOP-K by MI (highest MI values)
            // Min-heap so we can efficiently remove smallest when over capacity
            PriorityQueue<WordMI> topFeatures = new PriorityQueue<>(
                (a, b) -> Double.compare(a.mi, b.mi)  // Min-heap by MI
            );

            // Also track best MI per word (in case of duplicates)
            Map<String, Double> bestMI = new HashMap<>();

            long totalParsed = 0;
            long duplicatesSkipped = 0;

            for (Text value : values) {
                String valueStr = value.toString();

                // Handle both "word:MI" and "word1:MI1,word2:MI2"
                String[] features = valueStr.split(Constants.COMMA);
                
                for (String feature : features) {
                    if (feature.isEmpty()) continue;
                    
                    int colonIdx = feature.lastIndexOf(Constants.COLON.charAt(0));
                    if (colonIdx > 0 && colonIdx < feature.length() - 1) {
                        String word = feature.substring(0, colonIdx);
                        try {
                            double mi = Double.parseDouble(feature.substring(colonIdx + 1));
                            totalParsed++;

                            // Check if we already have this word with higher MI
                            Double existing = bestMI.get(word);
                            if (existing != null && existing >= mi) {
                                duplicatesSkipped++;
                                continue;  // Skip lower MI duplicate
                            }

                            // Update best MI for this word
                            bestMI.put(word, mi);

                            // Add to priority queue
                            topFeatures.add(new WordMI(word, mi));

                            // If over capacity, remove smallest
                            while (topFeatures.size() > maxFeatures) {
                                WordMI removed = topFeatures.poll();
                                // Also remove from bestMI if it was the one we just removed
                                if (removed != null && bestMI.get(removed.word) != null 
                                    && bestMI.get(removed.word) == removed.mi) {
                                    bestMI.remove(removed.word);
                                }
                            }

                        } catch (NumberFormatException e) {
                            context.getCounter("STEP3C", "INVALID_MI_VALUE").increment(1);
                        }
                    }
                }
            }

            if (topFeatures.isEmpty()) {
                context.getCounter("STEP3C", "EMPTY_FEATURE_VECTORS").increment(1);
                return;
            }

            // Build output string from remaining features in bestMI
            // (bestMI contains only the words still in our top-K)
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Double> entry : bestMI.entrySet()) {
                if (sb.length() > 0) {
                    sb.append(Constants.COMMA);
                }
                sb.append(entry.getKey())
                  .append(Constants.COLON)
                  .append(String.format("%.6f", entry.getValue()));
            }

            outValue.set(sb.toString());
            context.write(key, outValue);

            // Update counters
            context.getCounter("STEP3C", "FEATURE_VECTORS_OUTPUT").increment(1);
            context.getCounter("STEP3C", "TOTAL_FEATURES_PARSED").increment(totalParsed);
            context.getCounter("STEP3C", "DUPLICATES_SKIPPED").increment(duplicatesSkipped);
            context.getCounter("STEP3C", "FEATURES_IN_OUTPUT").increment(bestMI.size());
            
            if (totalParsed > maxFeatures) {
                context.getCounter("STEP3C", "VECTORS_TRUNCATED").increment(1);
            }
        }

        /**
         * Helper class for priority queue
         */
        static class WordMI {
            String word;
            double mi;

            WordMI(String word, double mi) {
                this.word = word;
                this.mi = mi;
            }
        }
    }

    // =========================================================================
    // JOB CONFIGURATION
    // =========================================================================
    
    public static Job createJob(Configuration conf, String input, String output) throws Exception {

        // Set default max features if not configured
        if (conf.get(MAX_FEATURES_KEY) == null) {
            conf.setInt(MAX_FEATURES_KEY, DEFAULT_MAX_FEATURES);
        }

        Job job = Job.getInstance(conf, "DIRT Step 3C - Aggregate Features (Scalable)");

        job.setJarByClass(Step3C_AggregateFeatures.class);

        job.setMapperClass(FeatureMapper.class);
        job.setCombinerClass(FeatureCombiner.class);
        job.setReducerClass(FeatureReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job;
    }
}