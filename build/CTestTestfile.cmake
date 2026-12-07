# CMake generated Testfile for 
# Source directory: /data/workspace/QQMail/Curator/curator-cpp
# Build directory: /data/workspace/QQMail/Curator/curator-cpp/build
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(curator.pipeline "/data/workspace/QQMail/Curator/curator-cpp/build/curator-tests")
set_tests_properties(curator.pipeline PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;22;add_test;/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;0;")
add_test(curator.cli "/usr/local/bin/cmake" "-DCLI=/data/workspace/QQMail/Curator/curator-cpp/build/curator-cpp" "-P" "/data/workspace/QQMail/Curator/curator-cpp/tests/cli_test.cmake")
set_tests_properties(curator.cli PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;23;add_test;/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;0;")
add_test(curator.score_filter "/data/workspace/QQMail/Curator/curator-cpp/build/curator-score-filter-tests")
set_tests_properties(curator.score_filter PROPERTIES  _BACKTRACE_TRIPLES "/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;28;add_test;/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;0;")
add_test(curator.score_filter_parity "/usr/local/bin/python3" "/data/workspace/QQMail/Curator/curator-cpp/tests/score_filter_parity.py" "/data/workspace/QQMail/Curator/curator-cpp/build/curator-cpp" "/data/workspace/QQMail/Curator/curator-cpp/build/curator-score-filter-tests")
set_tests_properties(curator.score_filter_parity PROPERTIES  SKIP_RETURN_CODE "77" _BACKTRACE_TRIPLES "/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;31;add_test;/data/workspace/QQMail/Curator/curator-cpp/CMakeLists.txt;0;")
