package com.example.utils;

import java.util.Set;
import java.util.HashSet;
import java.util.Arrays;

public class Constants {
    
    // ==================== POS TAGS ====================
    
    // Noun tags (valid slot fillers)
    public static final Set<String> NOUN_TAGS = new HashSet<>(Arrays.asList(
        "NN",    // Noun, singular or mass
        "NNS",   // Noun, plural
        "NNP",   // Proper noun, singular
        "NNPS"   // Proper noun, plural
    ));
    
    // Verb tags (valid path roots)
    public static final Set<String> VERB_TAGS = new HashSet<>(Arrays.asList(
        "VB",    // Verb, base form
        "VBD",   // Verb, past tense
        "VBG",   // Verb, gerund or present participle
        "VBN",   // Verb, past participle
        "VBP",   // Verb, non-3rd person singular present
        "VBZ"    // Verb, 3rd person singular present
    ));
    
    // Preposition tags (include in paths per assignment instructions)
    public static final Set<String> PREP_TAGS = new HashSet<>(Arrays.asList(
        "IN",    // Preposition or subordinating conjunction
        "TO"     // "to"
    ));
    
    // Adjective tags (content words, valid in paths)
    public static final Set<String> ADJ_TAGS = new HashSet<>(Arrays.asList(
        "JJ",    // Adjective
        "JJR",   // Adjective, comparative
        "JJS"    // Adjective, superlative
    ));
    
    // Adverb tags (content words, valid in paths)
    public static final Set<String> ADV_TAGS = new HashSet<>(Arrays.asList(
        "RB",    // Adverb
        "RBR",   // Adverb, comparative
        "RBS"    // Adverb, superlative
    ));
    
    // All content word tags (can appear in dependency paths)
    public static final Set<String> CONTENT_TAGS = new HashSet<>();
    static {
        CONTENT_TAGS.addAll(NOUN_TAGS);
        CONTENT_TAGS.addAll(VERB_TAGS);
        CONTENT_TAGS.addAll(ADJ_TAGS);
        CONTENT_TAGS.addAll(ADV_TAGS);
        CONTENT_TAGS.addAll(PREP_TAGS);  // Include prepositions per assignment
    }
    
    // ==================== AUXILIARY VERBS ====================
    
    // Auxiliary verbs to filter out (should not be path roots)
    public static final Set<String> AUX_VERBS = new HashSet<>(Arrays.asList(
        // Be verbs
        "be", "been", "being", "is", "are", "was", "were", "am",
        // Have verbs
        "have", "has", "had", "having",
        // Do verbs
        "do", "does", "did", "doing",
        // Modal verbs
        "will", "would", "shall", "should", 
        "may", "might", "can", "could", "must"
    ));
    
    // ==================== FUNCTIONAL MARKER RELATIONS ====================
    // These dependency relations indicate functional markers (not content words)
    // From Appendix A of Syntactic N-Grams documentation
    
    public static final Set<String> FUNCTIONAL_RELATIONS = new HashSet<>(Arrays.asList(
        "det",      // Determiner
        "poss",     // Possessive
        "neg",      // Negation
        "aux",      // Auxiliary
        "auxpass",  // Passive auxiliary
        "ps",       // Possessive ending
        "mark",     // Marker
        "complm",   // Complementizer
        "prt"       // Particle
    ));
    
    // ==================== SLOT NAMES ====================
    
    public static final String SLOT_X = "SlotX";
    public static final String SLOT_Y = "SlotY";
    
    // ==================== DELIMITERS ====================
    
    public static final String TAB = "\t";
    public static final String SPACE = " ";
    public static final String SLASH = "/";
    public static final String COLON = ":";
    public static final String COMMA = ",";
    public static final String ARROW_LEFT = "<-";
    public static final String ARROW_RIGHT = "->";
    
    // ==================== SPECIAL KEYS ====================
    
    public static final String TOTAL_COUNT_KEY = "TOTAL";
    
    // ==================== PATH CONSTRUCTION ====================
    
    // Path format: N:dep:POS<-word->POS:dep:N
    // Example: N:nsubj:V<-solve->V:dobj:N
    
    public static final String NOUN_SLOT = "N";
    public static final String VERB_SLOT = "V";
    
    // ==================== HELPER METHODS ====================
    
    /**
     * Check if a POS tag represents a noun
     */
    public static boolean isNoun(String posTag) {
        return NOUN_TAGS.contains(posTag);
    }
    
    /**
     * Check if a POS tag represents a verb
     */
    public static boolean isVerb(String posTag) {
        return VERB_TAGS.contains(posTag);
    }
    
    /**
     * Check if a POS tag represents a preposition
     */
    public static boolean isPreposition(String posTag) {
        return PREP_TAGS.contains(posTag);
    }
    
    /**
     * Check if a POS tag represents a content word
     */
    public static boolean isContentWord(String posTag) {
        return CONTENT_TAGS.contains(posTag);
    }
    
    /**
     * Check if a word is an auxiliary verb
     */
    public static boolean isAuxiliaryVerb(String word) {
        return AUX_VERBS.contains(word.toLowerCase());
    }
    
    /**
     * Check if a dependency relation is a functional marker
     */
    public static boolean isFunctionalRelation(String depRelation) {
        return FUNCTIONAL_RELATIONS.contains(depRelation);
    }
    
    /**
     * Get simplified POS category for path construction
     * N for nouns, V for verbs, etc.
     */
    public static String getSimplifiedPOS(String posTag) {
        if (NOUN_TAGS.contains(posTag)) return "N";
        if (VERB_TAGS.contains(posTag)) return "V";
        if (ADJ_TAGS.contains(posTag)) return "J";
        if (ADV_TAGS.contains(posTag)) return "R";
        if (PREP_TAGS.contains(posTag)) return "I";  // IN/TO → I
        return posTag;  // Return original if not recognized
    }
}