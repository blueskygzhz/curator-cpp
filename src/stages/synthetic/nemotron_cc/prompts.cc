#include "curator/stages/synthetic/nemotron_cc/prompts.h"

#include <string>

namespace curator {
namespace {
const std::string nemotron_cc_system_prompt_data = "A chat between a curious user and an artificial intelligence assistant. The assistant gives helpful, detailed, and polite answers to the questions.";
const std::string nemotron_cc_distill_system_prompt_data = "You are an artificial intelligence assistant. You carefully provide accurate, factual, thoughtful, nuanced answers, and are brilliant at reasoning.";
const std::string wikipedia_rephrasing_prompt_template_data = "For the following paragraph give me a diverse paraphrase of the same in high quality English language as in sentences on Wikipedia. Begin your answer on a separate line with \"Here is a paraphrased version:\".\n\nText: {document}";
const std::string diverse_qa_prompt_template_data = "Task:\nRead the text, ask questions and answer them.\n\nFollow these instructions:\n1. Ask diverse questions that require different cognitive skills or cover different aspects of the text.\n2. Ask questions in various forms such as:\n  - Yes/No questions that require determining whether a statement is true or false.\n  - Open-ended questions that begin with words like what, how, when, where, why and who.\n  - Multi-choice questions that offers two or more options to choose from. Include the options in the question.\n  - Comparison questions that compare two quantities or objects and determine the relationship between them.\n  - Reading comprehension questions that test the ability to understand and analyze the text.\n  - Problem-solving questions that test the ability to solve mathematical, physical, or logical problems.\n3. Focus on asking questions about factual information, important knowledge, or concrete details in the text.\n4. Write questions and answers using clear and concise language.\n5. Use plain text. Do not use Markdown.\n6. Each question and answer pair should be on a separate line. Tag the question with \"Question:\" and the answer with \"Answer:\".\n\nText:\n{document}\n\nTask:\nAfter reading the above text, ask up to 8 questions and provide the correct answers following the instructions. Give your response in this format:\n\nHere are the questions and answers based on the provided text:\n- Question: [first question] Answer: [first answer]\n- Question: [second question] Answer: [second answer]\n....";
const std::string distill_prompt_template_data = "Your task is to read and paraphrase the provided text following these instructions:\n- Aim to create a condensed but accurate and informative version of the original text, not a simplistic summary.\n- Capture and preserve the crucial information, key concepts, important values, factual details in the original text, while making it more readable and accessible.\n- Retain technical terms, specialized vocabulary, and complex concepts.\n- Retain examples, explanations of reasoning processes, and supporting evidence to maintain the text's depth and context.\n- Only include information that is present in the original text. Do not adding new or unsubstantiated claims.\n- Write the text in plain text without formatting.\n\nHere is the text:\n{document}\n\nTask:\nAfter thoroughly reading the above text, paraphrase it in high-quality and clear English following the instructions. Begin your response with \"Paraphrased Text:\".";
const std::string extract_knowledge_prompt_template_data = "Your task is to rewrite knowledge from the provided text following these instructions.\n- Rewrite the text as a passage or passages using easy-to-understand and high-quality English like sentences in textbooks and Wikipedia.\n- Focus on content in disciplines such as humanities, social sciences, natural sciences, technology, engineering, math, law and legal, business, management, art, education, agricultural sciences, politics, and history.\n- Disregard content that does not contain useful facts or knowledge.\n- Retain examples, explanations of reasoning processes, and supporting evidence to maintain the text's depth and context.\n- Do not add or alter details. Only restate what is already in the text.\n- Write in plain text.\n- Do not add titles, subtitles, note, or comment.\n\nText:\n{document}\n\nTask:\nRewrite facts and knowledge from the above text as a passage or passages following the instructions.";
const std::string knowledge_list_prompt_template_data = "Review the text and extract the key information. Follow these instructions:\n- Carefully read the above text and provide a concise and organized list of factual information, concrete details, key concepts, and important numbers and statistics extracted from the text.\n- Ensure each point is clear, specific, and supported by the original text.\n- Ensure the extract text is information-dense and easier to learn from.\n- Do not add titles or headings.\n\nText:\n{document}\n\nTask:\nExtract the factual information, concrete details, and key concepts from the above text following the instructions.";
}  // namespace

const std::string& nemotron_cc_system_prompt() {
    return nemotron_cc_system_prompt_data;
}

const std::string& nemotron_cc_distill_system_prompt() {
    return nemotron_cc_distill_system_prompt_data;
}

const std::string& wikipedia_rephrasing_prompt_template() {
    return wikipedia_rephrasing_prompt_template_data;
}

const std::string& diverse_qa_prompt_template() {
    return diverse_qa_prompt_template_data;
}

const std::string& distill_prompt_template() {
    return distill_prompt_template_data;
}

const std::string& extract_knowledge_prompt_template() {
    return extract_knowledge_prompt_template_data;
}

const std::string& knowledge_list_prompt_template() {
    return knowledge_list_prompt_template_data;
}

}  // namespace curator
