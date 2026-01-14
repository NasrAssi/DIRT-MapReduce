package com.example.steps;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import com.example.utils.Constants;

/**
 * Step 2: Count Aggregation for MI Calculation
 * 
 * This step computes three types of aggregated counts:
 *   - Job 2A: |p, slot, *|  → sum over all words for each path-slot
 *   - Job 2B: |*, slot, w|  → sum over all paths for each slot-word
 *   - Job 2C: |*, *, *|     → grand total of all counts
 * 
 * Input format (from Step1):
 *   path<TAB>slot<TAB>word<TAB>count
 * 
 * These counts are used in the MI formula:
 *   mi(p, slot, w) = log( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
 */
public class Step2_CountAggregation {

    // ==================== JOB 2A: Compute |p, slot, *| ====================
    // Sum counts for each (path, slot) pair across all words
    
    public static class MapperPathSlot extends Mapper<LongWritable, Text, Text, LongWritable> {
        
        private Text outputKey = new Text();
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            
            String line = value.toString();
            if (line == null || line.isEmpty()) {
                return;
            }
            
            try {
                // Input format: path<TAB>slot<TAB>word<TAB>count
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 4) {
                    context.getCounter("DIRT_STEP2A", "INVALID_LINES").increment(1);
                    return;
                }
                
                String path = parts[0];
                String slot = parts[1];
                // String word = parts[2];  // Not needed for this aggregation
                long count = Long.parseLong(parts[3].trim());
                
                // Emit: (path<TAB>slot) → count
                outputKey.set(path + Constants.TAB + slot);
                outputValue.set(count);
                context.write(outputKey, outputValue);
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP2A", "PARSE_ERRORS").increment(1);
            }
        }
    }
    
    public static class ReducerPathSlot extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            // Sum all counts for this (path, slot) pair
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            
            // Emit: (path<TAB>slot) → total_count
            outputValue.set(sum);
            context.write(key, outputValue);
        }
    }
    
    // ==================== JOB 2B: Compute |*, slot, w| ====================
    // Sum counts for each (slot, word) pair across all paths
    
    public static class MapperSlotWord extends Mapper<LongWritable, Text, Text, LongWritable> {
        
        private Text outputKey = new Text();
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            
            String line = value.toString();
            if (line == null || line.isEmpty()) {
                return;
            }
            
            try {
                // Input format: path<TAB>slot<TAB>word<TAB>count
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 4) {
                    context.getCounter("DIRT_STEP2B", "INVALID_LINES").increment(1);
                    return;
                }
                
                // String path = parts[0];  // Not needed for this aggregation
                String slot = parts[1];
                String word = parts[2];
                long count = Long.parseLong(parts[3].trim());
                
                // Emit: (slot<TAB>word) → count
                outputKey.set(slot + Constants.TAB + word);
                outputValue.set(count);
                context.write(outputKey, outputValue);
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP2B", "PARSE_ERRORS").increment(1);
            }
        }
    }
    
    public static class ReducerSlotWord extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            // Sum all counts for this (slot, word) pair
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            
            // Emit: (slot<TAB>word) → total_count
            outputValue.set(sum);
            context.write(key, outputValue);
        }
    }
    
    // ==================== JOB 2C: Compute |*, *, *| ====================
    // Sum all counts to get the grand total
    
    public static class MapperTotal extends Mapper<LongWritable, Text, Text, LongWritable> {
        
        private Text outputKey = new Text(Constants.TOTAL_COUNT_KEY);
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            
            String line = value.toString();
            if (line == null || line.isEmpty()) {
                return;
            }
            
            try {
                // Input format: path<TAB>slot<TAB>word<TAB>count
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 4) {
                    context.getCounter("DIRT_STEP2C", "INVALID_LINES").increment(1);
                    return;
                }
                
                long count = Long.parseLong(parts[3].trim());
                
                // Emit: ("TOTAL") → count
                // All mappers emit to the same key so they aggregate in one reducer
                outputValue.set(count);
                context.write(outputKey, outputValue);
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP2C", "PARSE_ERRORS").increment(1);
            }
        }
    }
    
    public static class ReducerTotal extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            // Sum ALL counts to get grand total
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            
            // Emit: ("TOTAL") → grand_total
            outputValue.set(sum);
            context.write(key, outputValue);
        }
    }
    
    // ==================== COMBINER (Optional - for efficiency) ====================
    // Since all operations are summation, we can use reducer as combiner
    // This is already done in MainDriver.java:
    //   job.setCombinerClass(ReducerPathSlot.class);  // etc.
}