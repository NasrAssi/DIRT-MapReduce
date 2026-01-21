package com.example.steps;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

import com.example.utils.Constants;

/**
 * Step 2: Count Aggregation for MI Calculation (Combined Single Job)
 * 
 * This step computes three types of aggregated counts in ONE job:
 *   - pathSlot: |p, slot, *|  → sum over all words for each path-slot
 *   - slotWord: |*, slot, w|  → sum over all paths for each slot-word
 *   - total:    |*, *, *|     → grand total of all counts
 * 
 * Input format (from Step1):
 *   path<TAB>slot<TAB>word<TAB>count
 * 
 * Output files:
 *   - pathSlot-r-00000: path<TAB>slot<TAB>count
 *   - slotWord-r-00000: slot<TAB>word<TAB>count
 *   - total-r-00000:    TOTAL<TAB>count
 * 
 * These counts are used in the MI formula:
 *   mi(p, slot, w) = log( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
 */
public class Step2_CountAggregation {

    // ==================== COMBINED MAPPER ====================
    
    public static class CombinedMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        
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
                    context.getCounter("DIRT_STEP2", "INVALID_LINES").increment(1);
                    return;
                }
                
                String path = parts[0];
                String slot = parts[1];
                String word = parts[2];
                long count = Long.parseLong(parts[3].trim());
                
                outputValue.set(count);
                
                // Emit for pathSlot: key = "A:" + path + TAB + slot
                outputKey.set("A:" + path + Constants.TAB + slot);
                context.write(outputKey, outputValue);
                
                // Emit for slotWord: key = "B:" + slot + TAB + word
                outputKey.set("B:" + slot + Constants.TAB + word);
                context.write(outputKey, outputValue);
                
                // Emit for total: key = "C:TOTAL"
                outputKey.set("C:TOTAL");
                context.write(outputKey, outputValue);
                
            } catch (NumberFormatException e) {
                context.getCounter("DIRT_STEP2", "PARSE_ERRORS").increment(1);
            }
        }
    }

    // ==================== COMBINED COMBINER ====================
    
    public static class CombinedCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            long sum = 0;
            for (LongWritable val : values) {
                sum += val.get();
            }
            
            outputValue.set(sum);
            context.write(key, outputValue);
        }
    }

    // ==================== COMBINED REDUCER ====================
    
    public static class CombinedReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private MultipleOutputs<Text, LongWritable> multipleOutputs;
        private Text outputKey = new Text();
        private LongWritable outputValue = new LongWritable();
        
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            multipleOutputs = new MultipleOutputs<>(context);
        }
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            // Sum all counts
            long sum = 0;
            for (LongWritable val : values) {
                sum += val.get();
            }
            
            String keyStr = key.toString();
            String actualKey = keyStr.substring(2);  // Remove "A:", "B:", or "C:" prefix
            
            outputKey.set(actualKey);
            outputValue.set(sum);
            
            if (keyStr.startsWith("A:")) {
                // pathSlot output: path<TAB>slot<TAB>count
                multipleOutputs.write("pathSlot", outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "PATH_SLOT_ENTRIES").increment(1);
            } else if (keyStr.startsWith("B:")) {
                // slotWord output: slot<TAB>word<TAB>count
                multipleOutputs.write("slotWord", outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "SLOT_WORD_ENTRIES").increment(1);
            } else if (keyStr.startsWith("C:")) {
                // total output: TOTAL<TAB>count
                multipleOutputs.write("total", outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "TOTAL_ENTRY").increment(1);
            }
        }
        
        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            // CRITICAL: Must close MultipleOutputs or data will be lost!
            multipleOutputs.close();
        }
    }
}