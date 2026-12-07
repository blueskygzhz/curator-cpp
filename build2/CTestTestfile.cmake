# CMake generated Testfile for 
# Source directory: /data/workspace/QQMail/curator-cpp
# Build directory: /data/workspace/QQMail/curator-cpp/build2
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(curator.pipeline "/data/workspace/QQMail/curator-cpp/build2/curator-tests")
set_tests_properties(curator.pipeline PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/curator-cpp/CMakeLists.txt;80;add_test;/data/workspace/QQMail/curator-cpp/CMakeLists.txt;0;")
add_test(curator.cli "/usr/local/bin/cmake" "-DCLI=/data/workspace/QQMail/curator-cpp/build2/curator-cpp" "-P" "/data/workspace/QQMail/curator-cpp/tests/cli_test.cmake")
set_tests_properties(curator.cli PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/curator-cpp/CMakeLists.txt;81;add_test;/data/workspace/QQMail/curator-cpp/CMakeLists.txt;0;")
add_test(curator.score_filter "/data/workspace/QQMail/curator-cpp/build2/curator-score-filter-tests")
set_tests_properties(curator.score_filter PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/curator-cpp/CMakeLists.txt;87;add_test;/data/workspace/QQMail/curator-cpp/CMakeLists.txt;0;")
add_test(curator.score_filter_parity "/usr/local/bin/python3" "/data/workspace/QQMail/curator-cpp/tests/score_filter_parity.py" "/data/workspace/QQMail/curator-cpp/build2/curator-cpp" "/data/workspace/QQMail/curator-cpp/build2/curator-score-filter-tests")
set_tests_properties(curator.score_filter_parity PROPERTIES  SKIP_RETURN_CODE "77" _BACKTRACE_TRIPLES "/data/workspace/QQMail/curator-cpp/CMakeLists.txt;90;add_test;/data/workspace/QQMail/curator-cpp/CMakeLists.txt;0;")
