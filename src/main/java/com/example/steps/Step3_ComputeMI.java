package com.example.steps;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import com.example.utils.Constants;

/**
 * Step 3: Compute Mutual Information (MI) for Each Triple
 * 
 * MI Formula:
 *   mi(p, slot, w) = log( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
 * 
 * Input:  Triples from Step1 (path<TAB>slot<TAB>word<TAB>count)
 * Cache:  Aggregated counts from Step2 (pathSlotCounts, slotWordCounts, totalCount)
 * Output: Feature vectors (path<TAB>slot<TAB>word1:mi1,word2:mi2,...)
 */
public class Step3_ComputeMI {

    // ==================== MAPPER ====================
    
    public static class MIMapper extends Mapper<LongWritable, Text, Text, Text> {
        
        private Map<String, Long> pathSlotCounts;    // |p, slot, *|
        private Map<String, Long> slotWordCounts;    // |*, slot, w|
        private long totalCount;                      // |*, *, *|
        
        private Text outputKey = new Text();
        private Text outputValue = new Text();
        
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            super.setup(context);
            
            pathSlotCounts = new HashMap<>();
            slotWordCounts = new HashMap<>();
            totalCount = 0;
            
            // Load files using symbolic link names
            loadPathSlotCounts("pathSlotCounts");
            loadSlotWordCounts("slotWordCounts");
            loadTotalCount("totalCount");
            
            // Validate
            if (pathSlotCounts.isEmpty()) {
                throw new IOException("Failed to load pathSlotCounts! File may be empty.");
            }
            if (slotWordCounts.isEmpty()) {
                throw new IOException("Failed to load slotWordCounts! File may be empty.");
            }
            if (totalCount == 0) {
                throw new IOException("Failed to load totalCount! Value is zero.");
            }
            
            context.getCounter("DIRT_STEP3", "PATH_SLOT_ENTRIES").increment(pathSlotCounts.size());
            context.getCounter("DIRT_STEP3", "SLOT_WORD_ENTRIES").increment(slotWordCounts.size());
            context.getCounter("DIRT_STEP3", "TOTAL_COUNT").increment(totalCount);
        }
        
        /**
         * Load |p, slot, *| counts from cache file
         * Format: path<TAB>slot<TAB>count
         */
        private void loadPathSlotCounts(String fileName) throws IOException {
            BufferedReader reader = new BufferedReader(new FileReader(fileName));
            String line;
            
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 3) {
                    // Key: path<TAB>slot
                    String key = parts[0] + Constants.TAB + parts[1];
                    long count = Long.parseLong(parts[2].trim());
                    pathSlotCounts.put(key, count);
                }
            }
            
            reader.close();
        }
        
        /**
         * Load |*, slot, w| counts from cache file
         * Format: slot<TAB>word<TAB>count
         */
        private void loadSlotWordCounts(String fileName) throws IOException {
            BufferedReader reader = new BufferedReader(new FileReader(fileName));
            String line;
            
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 3) {
                    // Key: slot<TAB>word
                    String key = parts[0] + Constants.TAB + parts[1];
                    long count = Long.parseLong(parts[2].trim());
                    slotWordCounts.put(key, count);
                }
            }
            
            reader.close();
        }
        
        /**
         * Load |*, *, *| total count from cache file
         * Format: TOTAL<TAB>count
         */
        private void loadTotalCount(String fileName) throws IOException {
            BufferedReader reader = new BufferedReader(new FileReader(fileName));
            String line;
            
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2 && parts[0].equals(Constants.TOTAL_COUNT_KEY)) {
                    totalCount = Long.parseLong(parts[1].trim());
                    break;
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
                // ========== 1. Parse the triple ==========
                // Input format: path<TAB>slot<TAB>word<TAB>count
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 4) {
                    context.getCounter("DIRT_STEP3", "INVALID_LINES").increment(1);
                    return;
                }
                
                String path = parts[0];
                String slot = parts[1];
                String word = parts[2];
                long tripleCount = Long.parseLong(parts[3].trim());  // |p, slot, w|
                
                // ========== 2. Look up aggregated counts ==========
                
                // |p, slot, *|
                String pathSlotKey = path + Constants.TAB + slot;
                Long pathSlotCount = pathSlotCounts.get(pathSlotKey);
                if (pathSlotCount == null || pathSlotCount == 0) {
                    context.getCounter("DIRT_STEP3", "MISSING_PATH_SLOT_COUNT").increment(1);
                    return;
                }
                
                // |*, slot, w|
                String slotWordKey = slot + Constants.TAB + word;
                Long slotWordCount = slotWordCounts.get(slotWordKey);
                if (slotWordCount == null || slotWordCount == 0) {
                    context.getCounter("DIRT_STEP3", "MISSING_SLOT_WORD_COUNT").increment(1);
                    return;
                }
                
                // ========== 3. Compute MI ==========
                // mi(p, slot, w) = log( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
                
                double numerator = (double) tripleCount * totalCount;
                double denominator = (double) pathSlotCount * slotWordCount;
                
                if (denominator == 0) {
                    context.getCounter("DIRT_STEP3", "ZERO_DENOMINATOR").increment(1);
                    return;
                }
                
                double mi = Math.log(numerator / denominator);
                
                // ========== 4. Emit: (path<TAB>slot) → (word:mi_value) ==========
                outputKey.set(pathSlotKey);
                outputValue.set(word + Constants.COLON + mi);
                context.write(outputKey, outputValue);
                
                context.getCounter("DIRT_STEP3", "MI_COMPUTED").increment(1);
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP3", "PARSE_ERRORS").increment(1);
            }
        }
    }
    
    // ==================== REDUCER ====================
    
    public static class MIReducer extends Reducer<Text, Text, Text, Text> {
        
        private Text outputValue = new Text();
        
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) 
                throws IOException, InterruptedException {
            
            // Collect all (word:mi) pairs for this path-slot
            StringBuilder featureVector = new StringBuilder();
            boolean first = true;
            int featureCount = 0;
            
            for (Text value : values) {
                if (!first) {
                    featureVector.append(Constants.COMMA);
                }
                featureVector.append(value.toString());
                first = false;
                featureCount++;
            }
            
            // Emit: (path<TAB>slot) → (word1:mi1,word2:mi2,...)
            outputValue.set(featureVector.toString());
            context.write(key, outputValue);
            
            context.getCounter("DIRT_STEP3", "FEATURE_VECTORS").increment(1);
            context.getCounter("DIRT_STEP3", "TOTAL_FEATURES").increment(featureCount);
        }
    }
}