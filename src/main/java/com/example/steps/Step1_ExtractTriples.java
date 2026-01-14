package com.example.steps;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import com.example.utils.Constants;
import com.example.utils.Stemmer;

/**
 * Step 1: Extract Triples from Biarcs
 * 
 * Input:  Biarc lines from Google Syntactic N-Grams
 * Output: (path, slot, word) → count
 * 
 * Biarc format:
 *   head_word<TAB>syntactic-ngram<TAB>total_count<TAB>counts_by_year
 * 
 * Token format:
 *   word/POS/dep-label/head-index
 */
public class Step1_ExtractTriples {

    // ==================== MAPPER ====================
    
    public static class TripleMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        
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
                // ========== 1. Parse biarc line ==========
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 3) {
                    return; // Invalid line
                }
                
                // parts[0] = head_word (we don't need this)
                // parts[1] = syntactic-ngram
                // parts[2] = total_count
                // parts[3+] = counts_by_year (we don't need this)
                
                String syntacticNgram = parts[1];
                long count;
                try {
                    count = Long.parseLong(parts[2].trim());
                } catch (NumberFormatException e) {
                    return; // Invalid count
                }
                
                // ========== 2. Parse tokens ==========
                String[] tokenStrings = syntacticNgram.split(Constants.SPACE);
                List<Token> tokens = new ArrayList<>();
                
                for (int i = 0; i < tokenStrings.length; i++) {
                    Token token = parseToken(tokenStrings[i], i + 1); // 1-indexed
                    if (token != null) {
                        tokens.add(token);
                    }
                }
                
                if (tokens.size() < 2) {
                    return; // Need at least 2 tokens for a path
                }
                
                // ========== 3. Find the root (head-index = 0) ==========
                Token root = null;
                for (Token token : tokens) {
                    if (token.headIndex == 0) {
                        root = token;
                        break;
                    }
                }
                
                if (root == null) {
                    return; // No root found
                }
                
                // ========== 4. Validate root is a verb and not auxiliary ==========
                if (!Constants.isVerb(root.pos)) {
                    return; // Root must be a verb
                }
                
                if (Constants.isAuxiliaryVerb(root.word)) {
                    return; // Skip auxiliary verbs
                }
                
                // ========== 5. Find noun slots ==========
                List<Token> nounSlots = new ArrayList<>();
                for (Token token : tokens) {
                    if (token == root) continue;
                    
                    if (Constants.isNoun(token.pos)) {
                        // Check if connected to root directly
                        if (token.headIndex == root.index) {
                            // IMPORTANT: Only accept valid slot relations!
                            if (isValidSlotRelation(token.depLabel)) {
                                nounSlots.add(token);
                            }
                        } else {
                            // Check if connected through a preposition
                            Token head = findTokenByIndex(tokens, token.headIndex);
                            if (head != null && Constants.isPreposition(head.pos) && head.headIndex == root.index) {
                                token.throughPrep = head.word;
                                token.depLabel = "prep_" + token.depLabel;  // Changed to "prep_pobj" format
                                nounSlots.add(token);
                            }
                        }
                    }
                }
                
                // ========== 6. Need exactly 2 noun slots ==========
                if (nounSlots.size() != 2) {
                    return; // Need exactly 2 nouns for SlotX and SlotY
                }
                
                // ========== 7. Determine SlotX and SlotY ==========
                // SlotX is typically the subject, SlotY is the object/complement
                Token slotX = null;
                Token slotY = null;
                
                for (Token noun : nounSlots) {
                    if (isSubjectRelation(noun.depLabel)) {
                        slotX = noun;
                    } else {
                        slotY = noun;
                    }
                }
                
                // If no clear subject/object distinction, assign by order
                if (slotX == null || slotY == null) {
                    slotX = nounSlots.get(0);
                    slotY = nounSlots.get(1);
                }
                
                // ========== 8. Build path string ==========
                String stemmedVerb = Stemmer.stemWord(root.word);
                if (stemmedVerb == null || stemmedVerb.isEmpty()) {
                    context.getCounter("DIRT", "EMPTY_VERB").increment(1);
                    return;
                }
                String path = buildPath(stemmedVerb, slotX.depLabel, slotY.depLabel);
                
                // ========== 9. Stem the noun slot fillers ==========
                String stemmedSlotX = Stemmer.stemWord(slotX.word);
                String stemmedSlotY = Stemmer.stemWord(slotY.word);
                
                // ========== 10. Emit triples ==========
                // Emit (path, SlotX, word) → count
                outputKey.set(path + Constants.TAB + Constants.SLOT_X + Constants.TAB + stemmedSlotX);
                outputValue.set(count);
                context.write(outputKey, outputValue);
                
                // Emit (path, SlotY, word) → count
                outputKey.set(path + Constants.TAB + Constants.SLOT_Y + Constants.TAB + stemmedSlotY);
                outputValue.set(count);
                context.write(outputKey, outputValue);
                
            } catch (Exception e) {
                // Log and skip malformed lines
                context.getCounter("DIRT", "PARSE_ERRORS").increment(1);
            }
        }
        
        /**
         * Parse a token string into a Token object
         * Format: word/POS/dep-label/head-index
         */
        private Token parseToken(String tokenStr, int index) {
            String[] parts = tokenStr.split("/");
            if (parts.length < 4) {
                return null;
            }
            
            Token token = new Token();
            token.word = parts[0].toLowerCase();
            
            // ADD THIS CHECK!
            if (token.word.isEmpty()) {
                return null;  // Skip tokens with empty words
            }
            
            token.pos = parts[1];
            token.depLabel = parts[2];
            token.index = index;
            
            try {
                token.headIndex = Integer.parseInt(parts[3]);
            } catch (NumberFormatException e) {
                return null;
            }
            
            return token;
        }
        
        /**
         * Find a token by its index
         */
        private Token findTokenByIndex(List<Token> tokens, int index) {
            for (Token token : tokens) {
                if (token.index == index) {
                    return token;
                }
            }
            return null;
        }
        
        /**
         * Check if a dependency relation indicates a subject
         */
        private boolean isSubjectRelation(String depLabel) {
            return depLabel.equals("nsubj") || 
                   depLabel.equals("nsubjpass") || 
                   depLabel.equals("csubj") ||
                   depLabel.equals("csubjpass") ||
                   depLabel.equals("subj");
        }
        
        /**
         * Build the path string
         * Format: verb:slotX_relation:slotY_relation
         * Example: "solv:nsubj:dobj" for "X solves Y"
         * Example: "die:nsubj:prep_pobj:of" for "X dies of Y"
         */
        private String buildPath(String stemmedVerb, String slotXRelation, String slotYRelation) {
            return stemmedVerb + Constants.COLON + slotXRelation + Constants.COLON + slotYRelation;
        }
        
        /**
         * Inner class to represent a token
         */
        private static class Token {
            String word;
            String pos;
            String depLabel;
            int index;      // 1-indexed position in the ngram
            int headIndex;  // 0 = root, otherwise points to head token
            String throughPrep = null; // If connected through a preposition
        }

        private static boolean isValidSlotRelation(String depLabel) {
            // Subject relations
            if (depLabel.equals("nsubj") || depLabel.equals("nsubjpass") || 
                depLabel.equals("csubj") || depLabel.equals("csubjpass")) {
                return true;
            }
            // Object relations
            if (depLabel.equals("dobj") || depLabel.equals("iobj") || depLabel.equals("pobj")) {
                return true;
            }
            // Preposition + object (already combined like "prep_pobj")
            if (depLabel.startsWith("prep_")) {
                return true;
            }
            return false;
        }
    }
    
    // ==================== REDUCER ====================
    
    public static class TripleReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        
        private LongWritable outputValue = new LongWritable();
        
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            // Sum all counts for the same triple
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            
            outputValue.set(sum);
            context.write(key, outputValue);
        }
    }
}