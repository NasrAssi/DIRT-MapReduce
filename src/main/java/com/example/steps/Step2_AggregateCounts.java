package com.example.steps;

import java.io.IOException;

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
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.utils.Constants;

/**
 * Step 2: Aggregate counts for MI computation using MultipleOutputs
 * 
 * Computes three types of counts needed for the MI formula:
 *   mi(p, slot, w) = log2( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
 * 
 * Input Format (from Step 1):
 *   path<TAB>slot<TAB>word<TAB>count
 * 
 * Output Files (via MultipleOutputs):
 *   pathSlot-r-*: path<TAB>slot<TAB>count   (|p, slot, *|)
 *   slotWord-r-*: slot<TAB>word<TAB>count   (|*, slot, w|)
 *   total-r-*:    TOTAL<TAB>count           (|*, *, *|)
 * 
 * Uses tagged keys with prefixes (A:, B:, C:) for routing to correct output.
 */
public class Step2_AggregateCounts {

    // Output names for MultipleOutputs
    private static final String PATHSLOT_OUTPUT = "pathSlot";
    private static final String SLOTWORD_OUTPUT = "slotWord";
    private static final String TOTAL_OUTPUT = "total";

    // Key prefixes for routing
    private static final String PREFIX_PATHSLOT = "A:";
    private static final String PREFIX_SLOTWORD = "B:";
    private static final String PREFIX_TOTAL = "C:";

    // ==================== MAPPER ====================
    
    /**
     * For each triple, emit 3 tagged records:
     *   A:path\tslot -> count  (for pathSlot aggregation)
     *   B:slot\tword -> count  (for slotWord aggregation)
     *   C:TOTAL -> count       (for total count)
     */
    public static class CountMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

        private Text outKey = new Text();
        private LongWritable outValue = new LongWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 4) {
                context.getCounter("DIRT_STEP2", "INVALID_INPUT").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];
            
            long count;
            try {
                count = Long.parseLong(parts[3].trim());
            } catch (NumberFormatException e) {
                context.getCounter("DIRT_STEP2", "INVALID_COUNT").increment(1);
                return;
            }

            outValue.set(count);

            // Emit for pathSlot count: |p, slot, *|
            outKey.set(PREFIX_PATHSLOT + path + Constants.TAB + slot);
            context.write(outKey, outValue);

            // Emit for slotWord count: |*, slot, w|
            outKey.set(PREFIX_SLOTWORD + slot + Constants.TAB + word);
            context.write(outKey, outValue);

            // Emit for total count: |*, *, *|
            outKey.set(PREFIX_TOTAL + Constants.TOTAL_COUNT_KEY);
            context.write(outKey, outValue);
        }
    }

    // ==================== COMBINER ====================
    
    /**
     * Local aggregation to reduce shuffle data
     */
    public static class SumCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {

        private LongWritable result = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            
            long sum = 0;
            for (LongWritable val : values) {
                sum += val.get();
            }
            
            result.set(sum);
            context.write(key, result);
        }
    }

    // ==================== REDUCER ====================
    
    /**
     * Sum counts and write to appropriate output file based on prefix tag
     */
    public static class MultiOutputReducer extends Reducer<Text, LongWritable, Text, Text> {

        private MultipleOutputs<Text, Text> multipleOutputs;

        @Override
        protected void setup(Context context) {
            multipleOutputs = new MultipleOutputs<>(context);
        }

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {

            // Sum all values
            long sum = 0;
            for (LongWritable val : values) {
                sum += val.get();
            }

            String keyStr = key.toString();
            String prefix = keyStr.substring(0, 2);
            String actualKey = keyStr.substring(2);

            Text outputKey = new Text(actualKey);
            Text outputValue = new Text(String.valueOf(sum));

            if (prefix.equals(PREFIX_PATHSLOT)) {
                // pathSlot: path<TAB>slot -> count
                multipleOutputs.write(PATHSLOT_OUTPUT, outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "PATH_SLOT_ENTRIES").increment(1);
                
            } else if (prefix.equals(PREFIX_SLOTWORD)) {
                // slotWord: slot<TAB>word -> count
                multipleOutputs.write(SLOTWORD_OUTPUT, outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "SLOT_WORD_ENTRIES").increment(1);
                
            } else if (prefix.equals(PREFIX_TOTAL)) {
                // total: TOTAL -> count
                multipleOutputs.write(TOTAL_OUTPUT, outputKey, outputValue);
                context.getCounter("DIRT_STEP2", "TOTAL_ENTRY").increment(1);
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            // CRITICAL: Must close MultipleOutputs or data will be lost!
            if (multipleOutputs != null) {
                multipleOutputs.close();
            }
        }
    }

    // ==================== JOB CONFIGURATION ====================
    
    /**
     * Create and configure the Step 2 job
     */
    public static Job createJob(Configuration conf, String input, String output) throws Exception {
        Job job = Job.getInstance(conf, "DIRT Step 2 - Aggregate Counts");

        job.setJarByClass(Step2_AggregateCounts.class);
        
        job.setMapperClass(CountMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(MultiOutputReducer.class);

        // Map output types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);

        // Reduce output types (for MultipleOutputs)
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        // Configure MultipleOutputs
        MultipleOutputs.addNamedOutput(job, PATHSLOT_OUTPUT, 
            TextOutputFormat.class, Text.class, Text.class);
        MultipleOutputs.addNamedOutput(job, SLOTWORD_OUTPUT, 
            TextOutputFormat.class, Text.class, Text.class);
        MultipleOutputs.addNamedOutput(job, TOTAL_OUTPUT, 
            TextOutputFormat.class, Text.class, Text.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job;
    }
}
