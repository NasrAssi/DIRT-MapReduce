package com.example;

import java.io.BufferedReader;
import java.io.InputStreamReader;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import com.example.steps.Step1_ExtractTriples;
import com.example.steps.Step2_AggregateCounts;
import com.example.steps.Step3A_JoinPathSlot;
import com.example.steps.Step3B_JoinSlotWordAndComputeMI;
import com.example.steps.Step3C_AggregateFeatures;
import com.example.steps.Step4_ComputeSimilarity;
import com.example.utils.Constants;

/**
 * Main Driver for Scalable DIRT Pipeline
 * 
 * Uses Secondary Sort (Reduce-Side Join) for Step 3 to avoid memory issues.
 * 
 * Pipeline:
 *   Step 1:  Extract triples from biarcs
 *   Step 2:  Aggregate counts (pathSlot, slotWord, total)
 *   Step 3A: Join triples with pathSlot counts (Secondary Sort)
 *   Step 3B: Join with slotWord counts + Compute MI (Secondary Sort)
 *   Step 3C: Aggregate feature vectors per (path, slot)
 *   Step 4:  Compute similarities for test pairs
 * 
 * Usage:
 *   hadoop jar dirt.jar com.example.MainDriver <input> <output> <positive> <negative>
 * 
 * Arguments:
 *   input    - Comma-separated biarc input paths (supports globs)
 *   output   - Base output directory
 *   positive - Path to positive predicate pairs file
 *   negative - Path to negative predicate pairs file
 * 
 * @author DIRT Implementation
 * @version 2.0 - Scalable with Secondary Sort
 */
public class MainDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: MainDriver <input> <output> <positivePreds> <negativePreds>");
            System.err.println();
            System.err.println("Arguments:");
            System.err.println("  input        : Comma-separated input paths (biarc files)");
            System.err.println("  output       : Base output directory");
            System.err.println("  positivePreds: Path to positive predicate pairs file");
            System.err.println("  negativePreds: Path to negative predicate pairs file");
            System.err.println();
            System.err.println("Example:");
            System.err.println("  hadoop jar dirt.jar com.example.MainDriver \\");
            System.err.println("    s3://bucket/biarcs/biarcs.00,s3://bucket/biarcs/biarcs.01 \\");
            System.err.println("    s3://bucket/output \\");
            System.err.println("    s3://bucket/test/positive-preds.txt \\");
            System.err.println("    s3://bucket/test/negative-preds.txt");
            return 1;
        }

        String input = args[0];
        String outputBase = args[1];
        String positivePreds = args[2];
        String negativePreds = args[3];

        Configuration conf = getConf();
        
        // Define output paths
        String step1Output = outputBase + "/step1-triples";
        String step2Output = outputBase + "/step2-counts";
        String step3aOutput = outputBase + "/step3a-join-pathslot";
        String step3bOutput = outputBase + "/step3b-mi";
        String step3cOutput = outputBase + "/step3c-features";
        String step4Output = outputBase + "/step4-similarities";

        long startTime = System.currentTimeMillis();

        printHeader("DIRT Pipeline - Discovery of Inference Rules from Text");
        System.out.println("Input:          " + input);
        System.out.println("Output Base:    " + outputBase);
        System.out.println("Positive Preds: " + positivePreds);
        System.out.println("Negative Preds: " + negativePreds);
        System.out.println();

        // ================================================================
        // STEP 1: Extract Triples
        // ================================================================
        printStepHeader(1, "Extract Triples from Biarcs");
        
        Path step1Path = new Path(step1Output);
        FileSystem step1Fs = FileSystem.get(step1Path.toUri(), conf);
        if (step1Fs.exists(step1Path)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job1 = Step1_ExtractTriples.createJob(conf, input, step1Output);
            if (!job1.waitForCompletion(true)) {
                System.err.println("Step 1 FAILED!");
                return 1;
            }
            printJobStats(job1, "Step 1");
        }

        // ================================================================
        // STEP 2: Aggregate Counts
        // ================================================================
        printStepHeader(2, "Aggregate Counts (pathSlot, slotWord, total)");

        Path step2Path = new Path(step2Output);
        FileSystem step2Fs = FileSystem.get(step2Path.toUri(), conf);
        if (step2Fs.exists(step2Path)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job2 = Step2_AggregateCounts.createJob(conf, step1Output, step2Output);
            if (!job2.waitForCompletion(true)) {
                System.err.println("Step 2 FAILED!");
                return 1;
            }
            printJobStats(job2, "Step 2");
        }

        // ================================================================
        // Read total count
        // ================================================================
        long totalCount = readTotalCount(conf, step2Output);
        System.out.println("\n*** Total count |*, *, *| = " + String.format("%,d", totalCount) + " ***\n");

        // ================================================================
        // STEP 3A: Join with PathSlot (Secondary Sort)
        // ================================================================
        printStepHeader(3, "A - Join Triples with PathSlot Counts (Secondary Sort)");

        String pathSlotInput = step2Output + "/pathSlot-r-*";

        Path step3aPath = new Path(step3aOutput);
        FileSystem step3aFs = FileSystem.get(step3aPath.toUri(), conf);
        if (step3aFs.exists(step3aPath)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job3a = Step3A_JoinPathSlot.createJob(conf, step1Output, pathSlotInput, step3aOutput);
            if (!job3a.waitForCompletion(true)) {
                System.err.println("Step 3A FAILED!");
                return 1;
            }
            printJobStats(job3a, "Step 3A");
        }

        // ================================================================
        // STEP 3B: Join with SlotWord + Compute MI (Secondary Sort)
        // ================================================================
        printStepHeader(3, "B - Join with SlotWord + Compute MI (Secondary Sort)");

        String slotWordInput = step2Output + "/slotWord-r-*";

        Path step3bPath = new Path(step3bOutput);
        FileSystem step3bFs = FileSystem.get(step3bPath.toUri(), conf);
        if (step3bFs.exists(step3bPath)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job3b = Step3B_JoinSlotWordAndComputeMI.createJob(
                conf, step3aOutput, slotWordInput, step3bOutput, totalCount);
            if (!job3b.waitForCompletion(true)) {
                System.err.println("Step 3B FAILED!");
                return 1;
            }
            printJobStats(job3b, "Step 3B");
        }

        // ================================================================
        // STEP 3C: Aggregate Features
        // ================================================================
        printStepHeader(3, "C - Aggregate Feature Vectors");

        Path step3cPath = new Path(step3cOutput);
        FileSystem step3cFs = FileSystem.get(step3cPath.toUri(), conf);
        if (step3cFs.exists(step3cPath)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job3c = Step3C_AggregateFeatures.createJob(conf, step3bOutput, step3cOutput);
            if (!job3c.waitForCompletion(true)) {
                System.err.println("Step 3C FAILED!");
                return 1;
            }
            printJobStats(job3c, "Step 3C");
        }

        // ================================================================
        // STEP 4: Compute Similarities
        // ================================================================
        printStepHeader(4, "Compute Similarities for Test Pairs");

        Path step4Path = new Path(step4Output);
        FileSystem step4Fs = FileSystem.get(step4Path.toUri(), conf);
        if (step4Fs.exists(step4Path)) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job4 = Step4_ComputeSimilarity.createJob(
                conf, step3cOutput, step4Output, positivePreds, negativePreds);
            if (!job4.waitForCompletion(true)) {
                System.err.println("Step 4 FAILED!");
                return 1;
            }
            printJobStats(job4, "Step 4");
        }

        // ================================================================
        // DONE
        // ================================================================
        long totalTime = System.currentTimeMillis() - startTime;
        
        printHeader("PIPELINE COMPLETED SUCCESSFULLY!");
        System.out.println("Total execution time: " + formatTime(totalTime));
        System.out.println();
        System.out.println("Output locations:");
        System.out.println("  Triples:       " + step1Output);
        System.out.println("  Counts:        " + step2Output);
        System.out.println("  Join PathSlot: " + step3aOutput);
        System.out.println("  MI Values:     " + step3bOutput);
        System.out.println("  Features:      " + step3cOutput);
        System.out.println("  Similarities:  " + step4Output);
        System.out.println();
        System.out.println("Final results: " + step4Output + "/part-r-00000");

        return 0;
    }

    /**
     * Read total count from Step 2 output
     */
    private long readTotalCount(Configuration conf, String step2Output) throws Exception {
        Path pattern = new Path(step2Output + "/total-r-*");
        FileSystem fs = FileSystem.get(pattern.toUri(), conf);
        FileStatus[] files = fs.globStatus(pattern);

        if (files == null || files.length == 0) {
            throw new RuntimeException("No total count files found at: " + pattern);
        }

        long total = 0;
        for (FileStatus status : files) {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(fs.open(status.getPath())))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split(Constants.TAB);
                    if (parts.length >= 2 && parts[0].equals(Constants.TOTAL_COUNT_KEY)) {
                        total += Long.parseLong(parts[1].trim());
                    }
                }
            }
        }

        if (total == 0) {
            throw new RuntimeException("Total count is 0! Check Step 2 output.");
        }

        return total;
    }

    /**
     * Print job statistics
     */
    private void printJobStats(Job job, String stepName) throws Exception {
        System.out.println();
        System.out.println(stepName + " completed successfully!");
        
        long mapInput = job.getCounters()
            .findCounter("org.apache.hadoop.mapreduce.TaskCounter", "MAP_INPUT_RECORDS").getValue();
        long mapOutput = job.getCounters()
            .findCounter("org.apache.hadoop.mapreduce.TaskCounter", "MAP_OUTPUT_RECORDS").getValue();
        long reduceOutput = job.getCounters()
            .findCounter("org.apache.hadoop.mapreduce.TaskCounter", "REDUCE_OUTPUT_RECORDS").getValue();
        
        System.out.println("  Map input records:     " + String.format("%,d", mapInput));
        System.out.println("  Map output records:    " + String.format("%,d", mapOutput));
        System.out.println("  Reduce output records: " + String.format("%,d", reduceOutput));
    }

    /**
     * Print a header line
     */
    private void printHeader(String title) {
        System.out.println();
        System.out.println(repeat("=", 70));
        System.out.println("  " + title);
        System.out.println(repeat("=", 70));
        System.out.println();
    }

    /**
     * Print step header
     */
    private void printStepHeader(int step, String description) {
        System.out.println();
        System.out.println(repeat("-", 70));
        System.out.println("STEP " + step + ": " + description);
        System.out.println(repeat("-", 70));
    }

    /**
     * Repeat a string n times
     */
    private String repeat(String str, int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append(str);
        }
        return sb.toString();
    }

    /**
     * Format milliseconds to human-readable time
     */
    private String formatTime(long millis) {
        long seconds = millis / 1000;
        long minutes = seconds / 60;
        long hours = minutes / 60;
        seconds = seconds % 60;
        minutes = minutes % 60;
        
        if (hours > 0) {
            return String.format("%d:%02d:%02d", hours, minutes, seconds);
        }
        return String.format("%d:%02d", minutes, seconds);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new MainDriver(), args);
        System.exit(exitCode);
    }
}
