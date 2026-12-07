#ifndef CURATOR_TASKS_SENTINELS_H
#define CURATOR_TASKS_SENTINELS_H


#include "curator/tasks/tasks.h"

namespace curator {

// Ports of upstream tasks/sentinels.py. Sentinel tasks carry no payload (num_items == 0) and
// get their task_id assigned by the executor adapter; they are stripped before the next stage.
class SentinelTask : public TaskBase {
public:
    std::size_t num_items() const { return 0; }
};

// Seeds a pipeline (the implicit root id "0").
class EmptyTask : public SentinelTask {
public:
    EmptyTask() { set_task_id_str("0"); }
    bool is_empty_task() const override { return true; }
};

// Marks a slot as intentionally filtered (resumability counter decrements).
class NoneTask : public SentinelTask {
public:
    bool is_sentinel() const override { return true; }
    bool is_none_task() const override { return true; }
};

// Marks a slot as failed -> retried on resume (counter is NOT decremented).
class FailedTask : public SentinelTask {
public:
    bool is_sentinel() const override { return true; }
    bool is_failed_task() const override { return true; }
};

}  // namespace curator

#endif
