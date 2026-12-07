set(input "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-input.jsonl")
file(WRITE "${input}" [=[{"body":"a","id":1}
{"body":"中文","id":2}
{"body":"\u4e2d\u6587","id":3}
{"body":"文档","id":4}
]=])

execute_process(
    COMMAND "${CLI}" --text-field body --min-length 2 --max-length 2 --dedup
    INPUT_FILE "${input}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"body":"中文","id":2}
{"body":"文档","id":4}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error MATCHES "read=4 written=2 dropped=2")
    message(FATAL_ERROR "Unexpected pipeline result: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" --min-length 3 --max-length 2
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "minimum text length exceeds")
    message(FATAL_ERROR "Expected a CLI argument error: ${status}\n${output}\n${error}")
endif()

file(APPEND "${input}" "{bad}\n")
execute_process(COMMAND "${CLI}" --text-field body
    INPUT_FILE "${input}"
    RESULT_VARIABLE status ERROR_VARIABLE error OUTPUT_QUIET)
if(NOT status STREQUAL "1" OR NOT error MATCHES "JSONL line 5: byte")
    message(FATAL_ERROR "Expected a JSONL input error: ${status}\n${error}")
endif()

set(first "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-first.jsonl")
set(second "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-second.jsonl")
set(unmatched "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-unmatched.jsonl")
file(WRITE "${first}" [=[{"text":"one two","id":1,"unused":true}
]=])
file(WRITE "${second}" [=[{"text":"three","tag":"tagged","id":2}
]=])
file(WRITE "${unmatched}" [=[{"unused":true}
]=])
execute_process(
    COMMAND "${CLI}" score-filter --filter word-count --min 1 --score-field words
      --input "${first}" --input "${unmatched}" --input "${second}"
      --input-field tag --input-field id --input-field text
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"id":1,"text":"one two","tag":null,"words":2}
{"id":2,"text":"three","tag":"tagged","words":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error MATCHES "input column 'tag' not found" OR NOT error MATCHES "none of the requested columns found")
    message(FATAL_ERROR "Unexpected file reader result: ${status}\n${output}\n${error}")
endif()

execute_process(
    COMMAND "${CLI}" score-filter --filter word-count --input "${unmatched}" --input-field text
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "none of the requested columns found in any")
    message(FATAL_ERROR "Expected reader to reject nonmatching files: ${status}\n${output}\n${error}")
endif()

execute_process(
    COMMAND "${CLI}" score-filter --filter word-count --input-field text --input-field id --min 1
    INPUT_FILE "${second}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"text\":\"three\",\"id\":2}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected stdin reader projection: ${status}\n${output}\n${error}")
endif()

execute_process(
    COMMAND "${CLI}" score-filter --filter word-count --input "${first}" --input "${input}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
string(FIND "${error}" "${input}: JSONL line 5: byte" error_position)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR error_position EQUAL -1)
    message(FATAL_ERROR "Expected reader error with source path and line: ${status}\n${output}\n${error}")
endif()

file(WRITE "${first}" [=[{"key":40,"body":"\u4e2d\u0000"}
{"key":1,"body":""}
{"key":2,"body":"Case"}
]=])
file(WRITE "${second}" [=[{"key":9223372036854775807,"body":"中\u0000"}
{"key":-9223372036854775808,"body":""}
{"key":-2,"body":"case"}
{"key":-3,"body":"Case"}
]=])
execute_process(COMMAND "${CLI}" exact-dedup --id-field key --text-field body --input "${first}" --input "${second}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"key":-9223372036854775808}
{"key":-3}
{"key":9223372036854775807}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected exact dedup result: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" exact-dedup --id-field key --text-field body
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Expected no IDs for unique input: ${status}\n${output}\n${error}")
endif()

file(APPEND "${second}" [=[{"key":40,"body":"distinct"}
]=])
execute_process(COMMAND "${CLI}" exact-dedup --id-field key --text-field body --input "${first}" --input "${second}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "record 8: repeated ID: 40")
    message(FATAL_ERROR "Expected duplicate input ID failure: ${status}\n${output}\n${error}")
endif()

foreach(invalid [=[{"id":1.0,"text":"a"}]=] [=[{"id":1,"text":null}]=] [=[{"text":"a"}]=])
    file(WRITE "${second}" "${invalid}\n")
    execute_process(COMMAND "${CLI}" exact-dedup --id-field id --input "${second}"
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "record 1:")
        message(FATAL_ERROR "Expected malformed row rejection: ${status}\n${output}\n${error}")
    endif()
endforeach()

set(ids "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-removal-ids.jsonl")
file(WRITE "${first}" [=[{"key":8,"body":"keep first"}
{"key":-7,"body":"drop"}
{"key":2,"body":"keep second"}
{"key":null,"body":"keep null"}
]=])
file(WRITE "${ids}" [=[{"id":-7}
{"id":-7}
{"id":404}
]=])
execute_process(COMMAND "${CLI}" remove-duplicates --input "${first}" --ids-to-remove "${ids}"
    --id-field key --drop-id-field --output-field body
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"body":"keep first"}
{"body":"keep second"}
{"body":"keep null"}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected duplicate removal: ${status}\n${output}\n${error}")
endif()

file(WRITE "${ids}" "")
# The key column contains a null, so pandas promotes it to float64 and to_json
# re-renders every value ("8" -> "8.0").
set(expected [=[{"key":8.0,"body":"keep first"}
{"key":-7.0,"body":"drop"}
{"key":2.0,"body":"keep second"}
{"key":null,"body":"keep null"}
]=])
execute_process(COMMAND "${CLI}" remove-duplicates --ids-to-remove "${ids}" --id-field key
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected)
    message(FATAL_ERROR "An empty removal list must keep all rows: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" remove-duplicates --ids-to-remove "${ids}" --id-field key --drop-id-field --output-field key
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "cannot output the ID column")
    message(FATAL_ERROR "Expected conflicting projection to fail: ${status}\n${output}\n${error}")
endif()

file(WRITE "${ids}" "{\"wrong\":-7}\n")
execute_process(COMMAND "${CLI}" remove-duplicates --ids-to-remove "${ids}" --id-field key
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "missing removal ID column")
    message(FATAL_ERROR "Expected missing removal ID field to fail: ${status}\n${output}\n${error}")
endif()

file(WRITE "${first}" [=[{"id":1,"text":"\u000b\tÉCOLE\r\n  İ Σ\u000c"}
{"id":2,"text":"école i\u0307 σ"}
{"id":3,"text":"école i\u0307 ς"}
{"id":4,"text":"école\u00a0i\u0307 σ"}
{"id":5,"text":"𐐀"}
{"id":6,"text":"𐐨"}
{"id":7,"text":"\u000b\t"}
{"id":8,"text":""}
{"id":9,"text":"\u0000a"}
{"id":10,"text":"a"}
]=])
execute_process(COMMAND "${CLI}" exact-dedup --id-field id --normalize-text
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
# cuDF IS_SPACE covers 0x09-0x0d and 0x20 only: NUL/unit-separator rows stay distinct.
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"id\":2}\n{\"id\":8}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected normalized duplicate IDs: ${status}\n${output}\n${error}")
endif()
execute_process(COMMAND "${CLI}" exact-dedup --id-field id
    INPUT_FILE "${first}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Text normalization must be opt-in: ${status}\n${output}\n${error}")
endif()

set(registry "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-normalization-registry.json")
file(REMOVE "${registry}")
file(WRITE "${second}" [=[{"text":" A\tB ","tag":"keep original"}
{"text":"a b","tag":"drop duplicate"}
]=])
execute_process(COMMAND "${CLI}" exact-dedup --normalize-text --input "${second}" --id-registry "${registry}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"_curator_dedup_id\":1}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected normalized auto IDs: ${status}\n${output}\n${error}")
endif()
file(WRITE "${ids}" "${output}")
execute_process(COMMAND "${CLI}" remove-duplicates --input "${second}" --id-registry "${registry}"
    --ids-to-remove "${ids}" --duplicate-id-field _curator_dedup_id --drop-id-field
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL [=[{"text":" A\tB ","tag":"keep original"}
]=] OR NOT error STREQUAL "")
    message(FATAL_ERROR "Normalized dedup must preserve the surviving original text: ${status}\n${output}\n${error}")
endif()

set(modify "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-modify.jsonl")
file(WRITE "${modify}" [=[{"text":"keep\ndrop\n\n x ","id":1}
{"text":"\"quoted\"","id":2}
{"text":"\"a\nb\"","id":3}
{"text":" \"q\" ","id":4}
{"text":"\"\"","id":5}
{"text":"a HTTP://X www.Y ftp://z","id":6}
{"text":"**bold** *it* _u_ [t](u)","id":7}
]=])

execute_process(COMMAND "${CLI}" modify --modifier line-remover --pattern "" --pattern drop --pattern " x "
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"keep","id":1}
{"text":"\"quoted\"","id":2}
{"text":"\"a\nb\"","id":3}
{"text":" \"q\" ","id":4}
{"text":"\"\"","id":5}
{"text":"a HTTP:\/\/X www.Y ftp:\/\/z","id":6}
{"text":"**bold** *it* _u_ [t](u)","id":7}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected line-remover output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" modify --modifier quotation-remover --output-field id --output-field text
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"id":1,"text":"keep\ndrop\n\n x "}
{"id":2,"text":"quoted"}
{"id":3,"text":"a\nb"}
{"id":4,"text":" \"q\" "}
{"id":5,"text":"\"\""}
{"id":6,"text":"a HTTP:\/\/X www.Y ftp:\/\/z"}
{"id":7,"text":"**bold** *it* _u_ [t](u)"}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected quotation-remover output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" modify --modifier url-remover --modifier markdown-remover --result-field out
    --output-field id --output-field out
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"id":1,"out":"keep\ndrop\n\n x "}
{"id":2,"out":"\"quoted\""}
{"id":3,"out":"\"a\nb\""}
{"id":4,"out":" \"q\" "}
{"id":5,"out":"\"\""}
{"id":6,"out":"a   ftp:\/\/z"}
{"id":7,"out":"bold it u u"}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected modifier chain output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${modify}" [=[{"text":"  abcdef  "}
]=])
execute_process(COMMAND "${CLI}" modify --modifier slicer --left-index 1 --right-index 4
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"text\":\"ab\"}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected slicer index output: ${status}\n${output}\n${error}")
endif()
execute_process(COMMAND "${CLI}" modify --modifier slicer --left-index -3 --no-strip
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"text\":\"f  \"}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected slicer negative index output: ${status}\n${output}\n${error}")
endif()
execute_process(COMMAND "${CLI}" modify --modifier slicer --left-text cd --right-text ef --exclude-right
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"text\":\"cd\"}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected slicer text output: ${status}\n${output}\n${error}")
endif()
execute_process(COMMAND "${CLI}" modify --modifier slicer --left-text zz
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL "{\"text\":\"\"}\n" OR NOT error STREQUAL "")
    message(FATAL_ERROR "Missing slicer bound must produce empty text: ${status}\n${output}\n${error}")
endif()

set(code "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-code.jsonl")
file(WRITE "${code}" [=[{"text":"print(\"too short\")","id":1}
{"text":"print(\"just\")\nprint(\"right\")","id":2}
{"text":"print(\"way\")\nprint(\"too\")\nprint(\"long\")\nprint(\"!\")","id":3}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter num-lines --min 2 --max 3 --score-field lines
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"print(\"just\")\nprint(\"right\")","id":2,"lines":2}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected num-lines output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":"no header","id":1}
{"text":"<?xml version=1.0>","id":2}
{"text":"slightly offset <?xml version=","id":3}
{"text":"<?xml version","id":4}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter xml-header --score-field header
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"no header","id":1,"header":0}
{"text":"<?xml version","id":4,"header":0}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected xml-header output: ${status}\n${output}\n${error}")
endif()
execute_process(COMMAND "${CLI}" score-filter --filter xml-header --prefix-length 30 --score-field header
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"no header","id":1,"header":0}
{"text":"<?xml version","id":4,"header":0}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected xml-header prefix output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":"full of alphabet","id":1}
{"text":"<>?$#@!","id":2}
{"text":"mixed <>","id":3}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter alpha-filter --score-field alpha
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"full of alphabet","id":1,"alpha":0.875}
{"text":"mixed <>","id":3,"alpha":0.625}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected alpha-filter output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":""}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter alpha-filter
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "ZeroDivisionError")
    message(FATAL_ERROR "Expected empty documents to fail like upstream: ${status}\n${output}\n${error}")
endif()

foreach(bad "score-filter --filter xml-header --min 1" "score-filter --filter xml-header --max 1"
        "score-filter --filter word-count --prefix-length 5" "score-filter --filter unknown"
        "score-filter --preset english --prefix-length 5")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()

foreach(bad "modify --modifier unknown" "modify --modifier slicer --left-index 1 --left-text a"
        "modify --modifier quotation-remover --pattern x" "modify --text-field text")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()

set(code_meta "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-code-meta.csv")
file(WRITE "${code_meta}" [=[extension,language,Include,Alphanum_threshold,Long_line_threshold,Alpha filter
cpp,c++,1,0.25,100,0.5
h,c++,0,,,
py,python,1,,,
,c++,1,,500,
]=])

set(per_extension "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-per-extension.jsonl")
file(WRITE "${per_extension}" [=[{"text":"short","id":1}
{"text":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","id":2}
{"text":"!@#$%^&*()_+","id":3}
{"text":"x\nx\nx\n","id":4}
]=])

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --extension cpp
    --metadata-file "${code_meta}" --score-field score
    INPUT_FILE "${per_extension}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"short","id":1,"score":1}
{"text":"x\nx\nx\n","id":4,"score":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected per-extension output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --extension h
    --metadata-file "${code_meta}" --score-field score
    INPUT_FILE "${per_extension}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
string(LENGTH "${output}" output_length)
if(NOT status STREQUAL "0" OR NOT output_length EQUAL 1 OR NOT error STREQUAL "")
    message(FATAL_ERROR "Excluded extensions must drop every document: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang python --extension py
    --metadata-file "${code_meta}" --score-field score
    INPUT_FILE "${per_extension}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"short","id":1,"score":1}
{"text":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","id":2,"score":1}
{"text":"!@#$%^&*()_+","id":3,"score":1}
{"text":"x\nx\nx\n","id":4,"score":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected unthresholded per-extension output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --no-extension
    --metadata-file "${code_meta}" --score-field score
    INPUT_FILE "${per_extension}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"short","id":1,"score":1}
{"text":"!@#$%^&*()_+","id":3,"score":1}
{"text":"x\nx\nx\n","id":4,"score":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected empty-extension output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --extension nope
    --metadata-file "${code_meta}" --score-field score
    INPUT_FILE "${per_extension}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
string(LENGTH "${output}" output_length)
set(expected [=[('c++', 'nope'):nope not in ext_to_filter
('c++', 'nope'):nope not in ext_to_filter
('c++', 'nope'):nope not in ext_to_filter
('c++', 'nope'):nope not in ext_to_filter
]=])
if(NOT status STREQUAL "0" OR NOT output_length EQUAL 1 OR NOT error STREQUAL expected)
    message(FATAL_ERROR "Missing extensions must report upstream's message: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c-sharp --extension cs
    --metadata-file "${code_meta}" INPUT_FILE "${per_extension}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "ValueError: Did not find filtering params")
    message(FATAL_ERROR "Expected unknown-language rejection: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --extension cpp
    --metadata-file "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-missing-meta.csv" INPUT_FILE "${per_extension}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "FileNotFoundError")
    message(FATAL_ERROR "Expected missing metadata rejection: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":""}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter per-extension --lang c++ --extension cpp
    --metadata-file "${code_meta}" INPUT_FILE "${code}"
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "ZeroDivisionError")
    message(FATAL_ERROR "Expected empty documents to fail like upstream: ${status}\n${output}\n${error}")
endif()

foreach(bad "score-filter --filter per-extension --lang c++ --extension cpp --min 1"
        "score-filter --filter per-extension --lang c++ --extension cpp --max 1"
        "score-filter --filter per-extension --lang c++ --extension cpp --ngram-size 2"
        "score-filter --filter per-extension --lang c++ --extension cpp --prefix-length 5"
        "score-filter --filter per-extension --lang c++ --extension cpp --count-all"
        "score-filter --filter per-extension --lang c++"
        "score-filter --filter per-extension --lang c++ --extension cpp --no-extension"
        "score-filter --filter word-count --extension cpp"
        "score-filter --filter word-count --no-extension"
        "score-filter --filter word-count --metadata-file ${code_meta}")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()

file(WRITE "${code}" [=[{"text":"visit http://safe.example.com now","id":1}
{"text":"see http://porn.example.com/x","id":2}
{"text":"http://%20porn%20.org and https://ok.test","id":3}
{"text":"no urls at all","id":4}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter pornographic-urls --score-field flagged
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"visit http:\/\/safe.example.com now","id":1,"flagged":0}
{"text":"no urls at all","id":4,"flagged":0}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected pornographic-urls output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":"prefix body","id":1}
{"text":"body suffix","id":2}
{"text":"pre body fix","id":3}
{"text":"\u4e2d\u6587\u5b57\u7b26\u4e32","id":4}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter substring --substring pre --position prefix --score-field hit
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"prefix body","id":1,"hit":1}
{"text":"pre body fix","id":3,"hit":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected substring prefix output: ${status}\n${output}\n${error}")
endif()

execute_process(COMMAND "${CLI}" score-filter --filter substring --substring fix --position suffix --score-field hit
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"body suffix","id":2,"hit":1}
{"text":"pre body fix","id":3,"hit":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected substring suffix output: ${status}\n${output}\n${error}")
endif()

foreach(bad "score-filter --filter substring --substring pre --position middle"
        "score-filter --filter substring --position prefix"
        "score-filter --filter substring --substring pre"
        "score-filter --filter substring --substring pre --position prefix --max 1"
        "score-filter --filter pornographic-urls --max 1"
        "score-filter --filter word-count --substring pre --position prefix")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()

set(hist_root "${CMAKE_CURRENT_BINARY_DIR}/curator-cli-histogram-cache")
file(WRITE "${hist_root}/histograms/checkpoint/edunov/cc60_multilingual/clean_hists/en" [=[a
c
]tail
z
]=])
file(WRITE "${hist_root}/histograms/checkpoint/edunov/cc60_multilingual/clean_hists/zz" [=[中文
文
x
]=])

file(WRITE "${code}" [=[{"text":"a","id":1}
{"text":"abc","id":2}
{"text":"  ac  ","id":3}
{"text":"ac","id":4}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter histogram --lang en --cache-dir "${hist_root}" --score-field hist
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"a","id":1,"hist":1}
{"text":"ac","id":4,"hist":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected histogram output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":"a","id":1}
{"text":"中","id":2}
{"text":"中文","id":3}
{"text":"xx","id":4}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter histogram --lang zz --threshold 0.5 --cache-dir "${hist_root}" --score-field hist
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
set(expected [=[{"text":"中","id":2,"hist":1}
{"text":"中文","id":3,"hist":1}
{"text":"xx","id":4,"hist":1}
]=])
if(NOT status STREQUAL "0" OR NOT output STREQUAL expected OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected histogram threshold output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${code}" [=[{"text":""}
]=])
execute_process(COMMAND "${CLI}" score-filter --filter histogram --lang en --cache-dir "${hist_root}"
    INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT output STREQUAL "" OR NOT error MATCHES "ZeroDivisionError")
    message(FATAL_ERROR "Expected empty documents to fail like upstream: ${status}\n${output}\n${error}")
endif()

foreach(bad "score-filter --filter histogram --lang missing --cache-dir ${hist_root}"
        "score-filter --filter histogram --lang en --cache-dir ${hist_root} --max 1"
        "score-filter --filter histogram --lang en --cache-dir ${hist_root} --threshold 0.8 --threshold-char ] --min 1"
        "score-filter --filter word-count --cache-dir ${hist_root}"
        "score-filter --filter token-count"
        "score-filter --filter fasttext-lang-id")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${code}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()

file(WRITE "${modify}" [=[{"text":"first line\n__label__body\nthird","id":9}
]=])
execute_process(COMMAND "${CLI}" modify --modifier fasttext-label --label "__label__cat" --output-field text
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL [=[{"text":"__label__cat first line  body third"}
]=] OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected fasttext-label output: ${status}\n${output}\n${error}")
endif()

file(WRITE "${modify}" [=[{"text":"privacy policy\n\nkeep me\n\nterms of use","id":10}
{"text":"head\n\nprivacy policy\n\nmiddle\n\ntail","id":11}
{"text":"lorem ipsum here\n\nbody","id":12}
]=])
execute_process(COMMAND "${CLI}" modify --modifier boilerplate-string --output-field text
    INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0" OR NOT output STREQUAL [=[{"text":"keep me"}
{"text":"head\n\nprivacy policy\n\nmiddle\n\ntail"}
{"text":""}
]=] OR NOT error STREQUAL "")
    message(FATAL_ERROR "Unexpected boilerplate-string output: ${status}\n${output}\n${error}")
endif()

foreach(bad "modify --modifier fasttext-label"
        "modify --modifier fasttext-label --label x --pattern y"
        "modify --modifier unicode-reformatter"
        "modify --modifier line-remover --label x"
        "modify --modifier boilerplate-string --label x"
        "modify --modifier boilerplate-string --pattern y")
    execute_process(COMMAND "${CLI}" ${bad}
        INPUT_FILE "${modify}" RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "2" OR NOT output STREQUAL "" OR NOT error MATCHES "curator-cpp: ")
        message(FATAL_ERROR "Expected argument rejection for '${bad}': ${status}\n${output}\n${error}")
    endif()
endforeach()
