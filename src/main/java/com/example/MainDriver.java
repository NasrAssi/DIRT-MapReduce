package com.example;


import java.net.URI;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.steps.Step1_ExtractTriples;
import com.example.steps.Step2_CountAggregation;
import com.example.steps.Step3_ComputeMI;
import com.example.steps.Step4_ComputeSimilarity;

public class MainDriver {

    public static void main(String[] args) throws Exception {
        
        // ==================== VALIDATE ARGUMENTS ====================
        if (args.length < 4) {
            System.err.println("Usage: MainDriver <input-path> <output-path> <positive-preds> <negative-preds>");
            System.err.println("  <input-path>     : S3 path to biarcs input files");
            System.err.println("  <output-path>    : S3 path for output");
            System.err.println("  <positive-preds> : S3 path to positive-preds.txt");
            System.err.println("  <negative-preds> : S3 path to negative-preds.txt");
            System.exit(1);
        }

        String inputPath = args[0];           // Biarcs input
        String outputPath = args[1];          // Base output path
        String positivePreds = args[2];       // positive-preds.txt location
        String negativePreds = args[3];       // negative-preds.txt location

        // ==================== DEFINE OUTPUT PATHS ====================
        String step1Output = outputPath + "/step1-triples";
        String step2aOutput = outputPath + "/step2a-path-slot-counts";
        String step2bOutput = outputPath + "/step2b-slot-word-counts";
        String step2cOutput = outputPath + "/step2c-total-count";
        String step3Output = outputPath + "/step3-mi-values";
        String step4Output = outputPath + "/step4-similarities";

        // ==================== STEP 1: Extract Triples ====================
        System.out.println("========== STEP 1: Extract Triples ==========");
        
        if (!runStep1(inputPath, step1Output)) {
            System.err.println("Step 1 failed!");
            System.exit(1);
        }
        System.out.println("Step 1 completed successfully.\n");

        // ==================== STEP 2A: Count |p, slot, *| ====================
        System.out.println("========== STEP 2A: Count |p, slot, *| ==========");
        
        if (!runStep2a(step1Output, step2aOutput)) {
            System.err.println("Step 2A failed!");
            System.exit(1);
        }
        System.out.println("Step 2A completed successfully.\n");

        // ==================== STEP 2B: Count |*, slot, w| ====================
        System.out.println("========== STEP 2B: Count |*, slot, w| ==========");
        
        if (!runStep2b(step1Output, step2bOutput)) {
            System.err.println("Step 2B failed!");
            System.exit(1);
        }
        System.out.println("Step 2B completed successfully.\n");

        // ==================== STEP 2C: Count |*, *, *| ====================
        System.out.println("========== STEP 2C: Count |*, *, *| ==========");
        
        if (!runStep2c(step1Output, step2cOutput)) {
            System.err.println("Step 2C failed!");
            System.exit(1);
        }
        System.out.println("Step 2C completed successfully.\n");

        // ==================== STEP 3: Compute MI ====================
        System.out.println("========== STEP 3: Compute MI ==========");
        
        if (!runStep3(step1Output, step3Output, step2aOutput, step2bOutput, step2cOutput)) {
            System.err.println("Step 3 failed!");
            System.exit(1);
        }
        System.out.println("Step 3 completed successfully.\n");

        // ==================== STEP 4: Compute Similarity ====================
        System.out.println("========== STEP 4: Compute Similarity ==========");
        
        if (!runStep4(step3Output, step4Output, positivePreds, negativePreds)) {
            System.err.println("Step 4 failed!");
            System.exit(1);
        }
        System.out.println("Step 4 completed successfully.\n");

        // ==================== DONE ====================
        System.out.println("============================================");
        System.out.println("All steps completed successfully!");
        System.out.println("Results available at: " + step4Output);
        System.out.println("MI values available at: " + step3Output);
        System.out.println("============================================");
    }

    // ==================== STEP 1: Extract Triples ====================
    private static boolean runStep1(String input, String output) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "DIRT Step 1 - Extract Triples");
        
        job.setJarByClass(MainDriver.class);
        
        // Set Mapper and Reducer
        job.setMapperClass(Step1_ExtractTriples.TripleMapper.class);
        job.setCombinerClass(Step1_ExtractTriples.TripleReducer.class);  // Use reducer as combiner for efficiency
        job.setReducerClass(Step1_ExtractTriples.TripleReducer.class);
        
        // Set output key/value types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        
        // Set input/output formats
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        // Set input/output paths
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }

    // ==================== STEP 2A: Count |p, slot, *| ====================
    private static boolean runStep2a(String input, String output) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "DIRT Step 2A - Path-Slot Counts");
        
        job.setJarByClass(MainDriver.class);
        
        job.setMapperClass(Step2_CountAggregation.MapperPathSlot.class);
        job.setCombinerClass(Step2_CountAggregation.ReducerPathSlot.class);
        job.setReducerClass(Step2_CountAggregation.ReducerPathSlot.class);
        
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }

    // ==================== STEP 2B: Count |*, slot, w| ====================
    private static boolean runStep2b(String input, String output) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "DIRT Step 2B - Slot-Word Counts");
        
        job.setJarByClass(MainDriver.class);
        
        job.setMapperClass(Step2_CountAggregation.MapperSlotWord.class);
        job.setCombinerClass(Step2_CountAggregation.ReducerSlotWord.class);
        job.setReducerClass(Step2_CountAggregation.ReducerSlotWord.class);
        
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }

    // ==================== STEP 2C: Count |*, *, *| ====================
    private static boolean runStep2c(String input, String output) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "DIRT Step 2C - Total Count");
        
        job.setJarByClass(MainDriver.class);
        
        job.setMapperClass(Step2_CountAggregation.MapperTotal.class);
        job.setCombinerClass(Step2_CountAggregation.ReducerTotal.class);
        job.setReducerClass(Step2_CountAggregation.ReducerTotal.class);
        
        // Use only 1 reducer to get single total
        job.setNumReduceTasks(1);
        
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }

    // ==================== STEP 3: Compute MI ====================
    private static boolean runStep3(String input, String output, 
                                String pathSlotCounts, String slotWordCounts, 
                                String totalCount) throws Exception {
        Configuration conf = new Configuration();
        
        Job job = Job.getInstance(conf, "DIRT Step 3 - Compute MI");
        
        job.setJarByClass(MainDriver.class);
        
        job.setMapperClass(Step3_ComputeMI.MIMapper.class);
        job.setReducerClass(Step3_ComputeMI.MIReducer.class);
        
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        // Use symbolic links to give unique names to cached files
        job.addCacheFile(new URI(pathSlotCounts + "/part-r-00000#pathSlotCounts"));
        job.addCacheFile(new URI(slotWordCounts + "/part-r-00000#slotWordCounts"));
        job.addCacheFile(new URI(totalCount + "/part-r-00000#totalCount"));
        
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }

    // ==================== STEP 4: Compute Similarity ====================
    private static boolean runStep4(String input, String output,
                                    String positivePreds, String negativePreds) throws Exception {
        Configuration conf = new Configuration();
        
        // Pass test set paths via configuration
        conf.set("positivePreds", positivePreds);
        conf.set("negativePreds", negativePreds);
        
        Job job = Job.getInstance(conf, "DIRT Step 4 - Compute Similarity");
        
        job.setJarByClass(MainDriver.class);
        
        job.setMapperClass(Step4_ComputeSimilarity.SimilarityMapper.class);
        job.setReducerClass(Step4_ComputeSimilarity.SimilarityReducer.class);
        
        // Use single reducer to have access to all path features
        job.setNumReduceTasks(1);
        
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        // Add test set files to distributed cache
        job.addCacheFile(new Path(positivePreds).toUri());
        job.addCacheFile(new Path(negativePreds).toUri());
        
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        
        return job.waitForCompletion(true);
    }
}