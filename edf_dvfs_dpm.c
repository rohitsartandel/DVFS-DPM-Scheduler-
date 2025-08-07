#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include <limits.h> 
#include <unistd.h> 
#include <float.h>  

#define MAX_TASKS 10
#define MAX_INSTANCES 100 // Max instances per task within hyperperiod (adjust if needed)
#define MAX_ACTUAL_TIMES 10 // Max actual execution times provided per task
#define MAX_EVENTS 3000     // Increased Max schedule events logged
#define TIME_PRECISION 1e-9 // Small value for floating point comparisons
#define SHUTDOWN_THRESHOLD 6.0 // Hardcoded threshold for DPS


typedef struct {
    int id;
    int phase;
    int period;
    int wcet;
    int deadline;
    int num_actual_times;
    double actual_et[MAX_ACTUAL_TIMES]; 
    double current_utilization_estimate; 
} Task;


typedef enum {
    READY,
    RUNNING,
    COMPLETED
} JobState;

typedef struct {
    int jobId;         
    int taskId;
    int instanceNum;
    double arrivalTime;
    double absoluteDeadline;
    double wcet; 
    double actual_et_work;
    double remaining_et_work; 
    double startTime;       
    double completionTime;
    double lastExecutionStartTime; 
    double totalExecutionTime;   
    double totalWaitingTime;  
    JobState state;
    int preemptions; 
    double responseTime;    
} Job;

typedef struct {
    double time;
    char eventType[20]; 
    int taskId;
    int jobId; 
    double frequency;
    char details[50];
} ScheduleEvent;


typedef enum {
    CPU_STATE_BUSY,
    CPU_STATE_IDLE,
    CPU_STATE_SHUTDOWN
} CpuExecutionState;

// Global Variables
Task tasks[MAX_TASKS];
int num_tasks = 0;
Job jobs[MAX_TASKS * MAX_INSTANCES]; 
int job_count = 0; 
Job *ready_queue[MAX_TASKS * MAX_INSTANCES];
int ready_queue_size = 0;
Job *completed_jobs[MAX_TASKS * MAX_INSTANCES];
int completed_job_count = 0;
Job *currently_running_job = NULL;
double current_time = 0.0;
double current_frequency = 1.0;
double available_frequencies[] = {0.4, 0.6, 0.8, 1.0}; 
int num_frequencies = sizeof(available_frequencies) / sizeof(double);
long hyperperiod = 0;

ScheduleEvent schedule_log[MAX_EVENTS];
int event_log_count = 0;

int total_cache_impact_points = 0;
int last_running_task_id = -1;
int total_system_preemptions = 0;

// Globals for DPM
CpuExecutionState cpu_state = CPU_STATE_IDLE; 
double cpu_wake_up_time = 0.0; // Time when CPU exits IDLE or SHUTDOWN

long gcd(long a, long b) { while (b) { a %= b; long temp = a; a = b; b = temp; } return a; }
long lcm(long a, long b) { if (a == 0 || b == 0) return 0; return labs((long long)a * b) / gcd(a, b); }
void get_task_instance_from_jobid(int globalJobId, int* taskId, int* instanceNum) { if (globalJobId >= 0 && globalJobId < job_count) { *taskId = jobs[globalJobId].taskId; *instanceNum = jobs[globalJobId].instanceNum; } else { *taskId = -1; *instanceNum = -1; } }

void log_event(double time, const char *type, int taskId, int jobId, double freq, const char *details) {
    if (event_log_count < MAX_EVENTS) {
        schedule_log[event_log_count].time = time;
        strncpy(schedule_log[event_log_count].eventType, type, 19); schedule_log[event_log_count].eventType[19] = '\0';
        schedule_log[event_log_count].taskId = taskId;
        schedule_log[event_log_count].jobId = jobId;
        schedule_log[event_log_count].frequency = freq;
        strncpy(schedule_log[event_log_count].details, details, 49); schedule_log[event_log_count].details[49] = '\0';
        event_log_count++;
    } else { fprintf(stderr, "Warning: Schedule log buffer full! Event at time %.3f (%s) not logged.\n", time, type); }
}

//CC-EDF Logic
void select_frequency() {
    double total_utilization = 0.0;
    for (int i = 0; i < num_tasks; ++i) total_utilization += tasks[i].current_utilization_estimate;
    double new_frequency = available_frequencies[num_frequencies - 1]; // Default max
    for (int i = 0; i < num_frequencies; ++i) { if (total_utilization <= available_frequencies[i] + TIME_PRECISION) { new_frequency = available_frequencies[i]; break; } }
    if (fabs(new_frequency - current_frequency) > TIME_PRECISION) {
         double old_freq = current_frequency; char detail_buf[50]; snprintf(detail_buf, 50, "Util=%.3f -> Freq %.2f", total_utilization, new_frequency);
         log_event(current_time, "FREQ_CHANGE", -1, -1, new_frequency, detail_buf); current_frequency = new_frequency;
    }
}
void add_to_ready_queue(Job *job) {
    int i = ready_queue_size;
    while (i > 0 && ready_queue[i - 1]->absoluteDeadline > job->absoluteDeadline + TIME_PRECISION) { ready_queue[i] = ready_queue[i - 1]; i--; }
    while (i > 0 && fabs(ready_queue[i-1]->absoluteDeadline - job->absoluteDeadline) < TIME_PRECISION && ready_queue[i-1]->taskId > job->taskId) { ready_queue[i] = ready_queue[i-1]; i--; }
    ready_queue[i] = job; ready_queue_size++; job->state = READY;
}
Job* peek_ready_queue() { return (ready_queue_size == 0) ? NULL : ready_queue[0]; }
Job* pop_from_ready_queue() {
    if (ready_queue_size == 0) return NULL; Job *job = ready_queue[0];
    for (int i = 0; i < ready_queue_size - 1; ++i) ready_queue[i] = ready_queue[i + 1];
    ready_queue_size--; return job;
}
void create_job_instance(int taskId, int instanceNum, double arrivalTime) {
    if (job_count >= MAX_TASKS * MAX_INSTANCES) { fprintf(stderr, "Error: Job pool exhausted! Cannot create T%d_%d.\n", taskId+1, instanceNum); exit(EXIT_FAILURE); }
    Job *new_job = &jobs[job_count]; new_job->jobId = job_count++;
    new_job->taskId = taskId; new_job->instanceNum = instanceNum; new_job->arrivalTime = arrivalTime;
    new_job->absoluteDeadline = arrivalTime + tasks[taskId].deadline; new_job->wcet = (double)tasks[taskId].wcet;
    int actual_et_index = (instanceNum - 1) % tasks[taskId].num_actual_times;
    if (tasks[taskId].num_actual_times > 0) new_job->actual_et_work = tasks[taskId].actual_et[actual_et_index];
    else new_job->actual_et_work = (double)tasks[taskId].wcet;
    new_job->remaining_et_work = new_job->actual_et_work; new_job->startTime = -1.0; new_job->completionTime = -1.0;
    new_job->lastExecutionStartTime = -1.0; new_job->totalExecutionTime = 0.0; new_job->totalWaitingTime = 0.0;
    new_job->state = READY; new_job->preemptions = 0;
    new_job->responseTime = -1.0; 
    char detail_buf[50]; snprintf(detail_buf, 50, "T%d_%d (ET=%.2f, D=%.1f)", taskId + 1, instanceNum, new_job->actual_et_work, new_job->absoluteDeadline);
    log_event(arrivalTime, "ARRIVAL", taskId, new_job->jobId, current_frequency, detail_buf);
    tasks[taskId].current_utilization_estimate = (double)tasks[taskId].wcet / tasks[taskId].period;
    select_frequency(); add_to_ready_queue(new_job);
}

double get_next_future_arrival_time(double current_time_local, long hyperperiod_local, int num_tasks_local, Task tasks_local[]) {
    double min_future_arrival = (double)hyperperiod_local + 1.0;
    for (int i = 0; i < num_tasks_local; ++i) {
        double next_arrival_for_task; int k = 0;
        while (1) {
            next_arrival_for_task = tasks_local[i].phase + k * tasks_local[i].period;
            if (next_arrival_for_task > current_time_local + TIME_PRECISION) break;
            long max_k = (tasks_local[i].period > 0) ? (hyperperiod_local - tasks_local[i].phase) / tasks_local[i].period + 2 : 1;
            if ( k > max_k ) { next_arrival_for_task = hyperperiod_local + 1.0; break; } k++;
        }
        if (next_arrival_for_task < min_future_arrival && next_arrival_for_task <= hyperperiod_local + TIME_PRECISION) min_future_arrival = next_arrival_for_task;
    }
    return (min_future_arrival > hyperperiod_local + TIME_PRECISION) ? -1.0 : min_future_arrival;
}


//Reverse EDF Slack Calculation (Ignoring Jobs >= Hyperperiod)
double calculate_reverse_edf_slack(double current_time_local) {
    double min_lst = DBL_MAX; 
    for (int i = 0; i < num_tasks; ++i) {
        double next_relevant_arrival = -1.0;
        int k = 0;
        while(1) {
            double arrival_candidate = tasks[i].phase + k * tasks[i].period;
            if (arrival_candidate > current_time_local + TIME_PRECISION) {
                 if (arrival_candidate < (double)hyperperiod - TIME_PRECISION) { next_relevant_arrival = arrival_candidate; }
                 break;
            }
            long max_k = (tasks[i].period > 0) ? ((long)hyperperiod - tasks[i].phase) / tasks[i].period + 5 : 1;
             if (k > max_k) break;
            k++;
        }
        if (next_relevant_arrival >= 0) {
            double absolute_deadline = next_relevant_arrival + tasks[i].deadline;
            double lst = absolute_deadline - (double)tasks[i].wcet;
            if (lst > current_time_local + TIME_PRECISION) { if (lst < min_lst) min_lst = lst; }
            else { return 0.0; }
        }
    }
    double available_time_end = (double)hyperperiod;
    if (min_lst < DBL_MAX) { available_time_end = fmin(min_lst, (double)hyperperiod); }
    double slack = available_time_end - current_time_local;
    return (slack > TIME_PRECISION) ? slack : 0.0;
}


//Simulation
void run_scheduler() {
    log_event(0.0, "INIT", -1, -1, current_frequency, "Simulation Start");
    total_cache_impact_points = 0; last_running_task_id = -1;
    total_system_preemptions = 0; 
    cpu_state = CPU_STATE_IDLE; cpu_wake_up_time = 0.0;
    for (int i = 0; i < num_tasks; ++i) if (tasks[i].phase == 0) create_job_instance(i, 1, 0.0);
    int loop_count = 0;
    while (current_time < hyperperiod + TIME_PRECISION) {
        loop_count++; if (loop_count > MAX_EVENTS * 5) { printf("!!!! SAFETY BREAK: Exceeded loop count limit (%d). Possible infinite loop. Time=%.4f\n", MAX_EVENTS*5, current_time); log_event(current_time, "ERROR", -1, -1, current_frequency, "Infinite loop suspected"); break; }

        //Handle Wake-up
        if ((cpu_state == CPU_STATE_IDLE || cpu_state == CPU_STATE_SHUTDOWN) && current_time >= cpu_wake_up_time - TIME_PRECISION) {
            if (cpu_state == CPU_STATE_SHUTDOWN) log_event(current_time, "SHUTDOWN_END", -1, -1, current_frequency, "CPU Wake");
            else log_event(current_time, "IDLE_END", -1, -1, current_frequency, "CPU Active Check");
            cpu_state = CPU_STATE_BUSY; last_running_task_id = -1;
        }

        //Advance time if Idle/Shutdown
        if (cpu_state == CPU_STATE_SHUTDOWN || cpu_state == CPU_STATE_IDLE) {
             double time_to_advance = cpu_wake_up_time - current_time;
             double next_arrival = get_next_future_arrival_time(current_time, hyperperiod, num_tasks, tasks);
             if (next_arrival >= 0 && next_arrival < (double)hyperperiod - TIME_PRECISION && next_arrival < cpu_wake_up_time + TIME_PRECISION) {
                 time_to_advance = next_arrival - current_time;
             }
             if (time_to_advance < TIME_PRECISION) time_to_advance = 0;
             if (current_time + time_to_advance > hyperperiod + TIME_PRECISION) time_to_advance = hyperperiod - current_time;
             if (time_to_advance > TIME_PRECISION) {
                 current_time += time_to_advance;
                 for (int i = 0; i < num_tasks; ++i) {
                     int is_arrival = 0; if (fabs(current_time - tasks[i].phase) < TIME_PRECISION) is_arrival = 1; else if (current_time > tasks[i].phase - TIME_PRECISION && tasks[i].period > 0) { double rem = fmod(current_time - tasks[i].phase + TIME_PRECISION/2.0, (double)tasks[i].period); if (fabs(rem) < TIME_PRECISION || fabs(rem - tasks[i].period) < TIME_PRECISION) is_arrival = 1; }
                     if(is_arrival && current_time < (double)hyperperiod - TIME_PRECISION) {
                         int instance_num = (tasks[i].period > 0) ? (int)round((current_time - tasks[i].phase) / tasks[i].period) + 1 : 1; if (instance_num <= 0) instance_num = 1;
                         int already_exists = 0; if(currently_running_job && currently_running_job->taskId == i && currently_running_job->instanceNum == instance_num) already_exists = 1; if(!already_exists) for(int k=0; k < ready_queue_size; ++k) if(ready_queue[k]->taskId == i && ready_queue[k]->instanceNum == instance_num) { already_exists = 1; break; } if(!already_exists) for(int k=0; k < completed_job_count; ++k) if(completed_jobs[k]->taskId == i && completed_jobs[k]->instanceNum == instance_num) { already_exists = 1; break; }
                         if (!already_exists) { create_job_instance(i, instance_num, current_time); }
                     }
                 }
             }
             continue;
        }

        //CPU is BUSY or checking
        int completed_now = 0; int arrived_now = 0; int state_changed = 0;

        //Check completion
        if (currently_running_job != NULL && currently_running_job->remaining_et_work < TIME_PRECISION) {
            Job *completed_job = currently_running_job; last_running_task_id = completed_job->taskId; currently_running_job = NULL; cpu_state = CPU_STATE_IDLE;
            completed_job->completionTime = current_time; completed_job->state = COMPLETED;
            int already_completed = 0; for(int cj=0; cj < completed_job_count; ++cj) if (completed_jobs[cj]->jobId == completed_job->jobId) already_completed = 1; if (!already_completed) completed_jobs[completed_job_count++] = completed_job;
            char detail_buf[50]; snprintf(detail_buf, 50, "T%d_%d finished", completed_job->taskId + 1, completed_job->instanceNum); log_event(current_time, "COMPLETE", completed_job->taskId, completed_job->jobId, current_frequency, detail_buf);
            tasks[completed_job->taskId].current_utilization_estimate = completed_job->actual_et_work / tasks[completed_job->taskId].period; select_frequency(); completed_now = 1; state_changed = 1;
        }

        //Check arrivals (strictly before H)
        if (!completed_now) {
             for (int i = 0; i < num_tasks; ++i) {
                 int is_arrival = 0; if (fabs(current_time - tasks[i].phase) < TIME_PRECISION) is_arrival = 1; else if (current_time > tasks[i].phase - TIME_PRECISION && tasks[i].period > 0) { double rem = fmod(current_time - tasks[i].phase + TIME_PRECISION/2.0, (double)tasks[i].period); if (fabs(rem) < TIME_PRECISION || fabs(rem - tasks[i].period) < TIME_PRECISION) is_arrival = 1; }
                 if(is_arrival && current_time < (double)hyperperiod - TIME_PRECISION) {
                     int instance_num = (tasks[i].period > 0) ? (int)round((current_time - tasks[i].phase) / tasks[i].period) + 1 : 1; if (instance_num <= 0) instance_num = 1;
                     int already_exists = 0; if(currently_running_job && currently_running_job->taskId == i && currently_running_job->instanceNum == instance_num) already_exists = 1; if(!already_exists) for(int k=0; k < ready_queue_size; ++k) if(ready_queue[k]->taskId == i && ready_queue[k]->instanceNum == instance_num) { already_exists = 1; break; } if(!already_exists) for(int k=0; k < completed_job_count; ++k) if(completed_jobs[k]->taskId == i && completed_jobs[k]->instanceNum == instance_num) { already_exists = 1; break; }
                     if (!already_exists) { create_job_instance(i, instance_num, current_time); arrived_now = 1; state_changed = 1; }
                 }
             }
        }

        //Make Scheduling Decision
        Job *previous_running_job = currently_running_job; Job *next_job_edf = peek_ready_queue();

        //Check Preemption (Counts total preemptions)
        if (previous_running_job != NULL) {
            if (next_job_edf != NULL && next_job_edf->absoluteDeadline < previous_running_job->absoluteDeadline - TIME_PRECISION) {
                char detail_buf[50]; snprintf(detail_buf, 50, "T%d_%d by T%d_%d", previous_running_job->taskId + 1, previous_running_job->instanceNum, next_job_edf->taskId + 1, next_job_edf->instanceNum); log_event(current_time, "PREEMPT", previous_running_job->taskId, previous_running_job->jobId, current_frequency, detail_buf);
                previous_running_job->preemptions++;
                total_system_preemptions++; 
                previous_running_job->state = READY; last_running_task_id = previous_running_job->taskId; add_to_ready_queue(previous_running_job);
                currently_running_job = NULL; cpu_state = CPU_STATE_IDLE; state_changed = 1;
            }
        }

        //Dispatch
        if (currently_running_job == NULL && ready_queue_size > 0) {
            currently_running_job = pop_from_ready_queue(); cpu_state = CPU_STATE_BUSY;
            if (last_running_task_id != -1 && last_running_task_id != currently_running_job->taskId) total_cache_impact_points++;
            last_running_task_id = currently_running_job->taskId;
            currently_running_job->state = RUNNING; currently_running_job->lastExecutionStartTime = current_time; if (currently_running_job->startTime < 0) currently_running_job->startTime = current_time;
            char detail_buf[50]; snprintf(detail_buf, 50, "T%d_%d (Rem=%.2f)", currently_running_job->taskId + 1, currently_running_job->instanceNum, currently_running_job->remaining_et_work); log_event(current_time, "START", currently_running_job->taskId, currently_running_job->jobId, current_frequency, detail_buf);
            state_changed = 1;
        }

        //Handle Idle/Shutdown
        if (currently_running_job == NULL && ready_queue_size == 0) {
            if (cpu_state != CPU_STATE_IDLE && cpu_state != CPU_STATE_SHUTDOWN) {
                double available_slack = calculate_reverse_edf_slack(current_time); char detail_buf[50];
                if (available_slack >= SHUTDOWN_THRESHOLD - TIME_PRECISION) {
                    cpu_state = CPU_STATE_SHUTDOWN; cpu_wake_up_time = current_time + available_slack; if (cpu_wake_up_time > hyperperiod) cpu_wake_up_time = hyperperiod;
                    snprintf(detail_buf, 50, "Slack=%.3f >= Thr=%.1f -> Shutdown", available_slack, SHUTDOWN_THRESHOLD); log_event(current_time, "SHUTDOWN_START", -1, -1, current_frequency, detail_buf);
                } else {
                    cpu_state = CPU_STATE_IDLE; double next_arrival = get_next_future_arrival_time(current_time, hyperperiod, num_tasks, tasks);
                    if (next_arrival >= 0 && next_arrival < (double)hyperperiod - TIME_PRECISION) cpu_wake_up_time = next_arrival;
                    else cpu_wake_up_time = hyperperiod;
                    snprintf(detail_buf, 50, "Slack=%.3f < Thr=%.1f -> Idle", available_slack, SHUTDOWN_THRESHOLD); log_event(current_time, "IDLE_START", -1, -1, current_frequency, detail_buf);
                }
                last_running_task_id = -1; state_changed = 1;
            }
        }

        //Determine Time to Next Event
        double time_to_next_event = (double)hyperperiod - current_time;
        if (cpu_state == CPU_STATE_BUSY) {
            double next_future_arrival_t = get_next_future_arrival_time(current_time, hyperperiod, num_tasks, tasks);
            if (next_future_arrival_t >= 0 && next_future_arrival_t < (double)hyperperiod - TIME_PRECISION) {
                 double time_to_next_arrival = next_future_arrival_t - current_time;
                 if (time_to_next_arrival < time_to_next_event && time_to_next_arrival > TIME_PRECISION) time_to_next_event = time_to_next_arrival;
            }
            if (currently_running_job != NULL && current_frequency > TIME_PRECISION) { double time_to_completion = (currently_running_job->remaining_et_work > TIME_PRECISION) ? currently_running_job->remaining_et_work / current_frequency : 0.0; if (time_to_completion < 0) time_to_completion = 0.0; if (time_to_completion < time_to_next_event + TIME_PRECISION) time_to_next_event = time_to_completion; }
            if (time_to_next_event < TIME_PRECISION) { if (current_time < hyperperiod - TIME_PRECISION) { if (next_future_arrival_t >= 0 && next_future_arrival_t < (double)hyperperiod - TIME_PRECISION && next_future_arrival_t > current_time + TIME_PRECISION) time_to_next_event = next_future_arrival_t - current_time; else time_to_next_event = 0; } else time_to_next_event = 0; }
            if (current_time + time_to_next_event > hyperperiod + TIME_PRECISION) time_to_next_event = hyperperiod - current_time; if (time_to_next_event < 0) time_to_next_event = 0;
        } else time_to_next_event = 0;

        //Advance Time & Process Work
        if (cpu_state == CPU_STATE_BUSY && time_to_next_event > 0) {
            if (currently_running_job != NULL && current_frequency > TIME_PRECISION) {
                double work_done = current_frequency * time_to_next_event; if (work_done > currently_running_job->remaining_et_work + TIME_PRECISION) work_done = currently_running_job->remaining_et_work; if (work_done < 0) work_done = 0;
                currently_running_job->remaining_et_work -= work_done; currently_running_job->totalExecutionTime += time_to_next_event;
            }
            for (int i = 0; i < ready_queue_size; ++i) ready_queue[i]->totalWaitingTime += time_to_next_event;
            current_time += time_to_next_event;
        }

        //Loop Termination Checks
        if (current_time >= hyperperiod - TIME_PRECISION) {
            if (currently_running_job != NULL && currently_running_job->remaining_et_work < TIME_PRECISION) {
                Job *completed_job = currently_running_job; currently_running_job = NULL; completed_job->completionTime = hyperperiod; completed_job->state = COMPLETED;
                int already_completed = 0; for(int cj=0; cj < completed_job_count; ++cj) if (completed_jobs[cj]->jobId == completed_job->jobId) already_completed = 1; if (!already_completed) completed_jobs[completed_job_count++] = completed_job;
                char detail_buf[50]; snprintf(detail_buf, 50, "T%d_%d finished", completed_job->taskId + 1, completed_job->instanceNum); log_event(hyperperiod, "COMPLETE", completed_job->taskId, completed_job->jobId, current_frequency, detail_buf);
            } break;
        }
        if (fabs(time_to_next_event) < TIME_PRECISION && !state_changed && cpu_state == CPU_STATE_BUSY) { double next_arrival = get_next_future_arrival_time(current_time, hyperperiod, num_tasks, tasks); if (currently_running_job == NULL && ready_queue_size == 0 && (next_arrival < 0 || next_arrival >= (double)hyperperiod - TIME_PRECISION)) { log_event(current_time, "STALLED", -1, -1, current_frequency, "No progress possible"); break; } }
    } 

    if (cpu_state == CPU_STATE_IDLE) log_event(hyperperiod, "IDLE_END", -1, -1, current_frequency, ""); if (cpu_state == CPU_STATE_SHUTDOWN) log_event(hyperperiod, "SHUTDOWN_END", -1, -1, current_frequency, ""); if (current_time < hyperperiod) current_time = hyperperiod;
    log_event(current_time, "END", -1, -1, current_frequency, "Simulation End"); printf("\nSimulation Finished at time %.4f\n", current_time);
}


int read_tasks(const char *filename) { 
    FILE *fp = fopen(filename, "r"); if (!fp) { perror("Error opening Input.txt"); return 0; }
    if (fscanf(fp, "%d", &num_tasks) != 1) { fprintf(stderr, "Error reading number of tasks from %s\n", filename); fclose(fp); return 0; }
    if (num_tasks > MAX_TASKS || num_tasks <= 0) { fprintf(stderr, "Error: Invalid number of tasks (%d). Must be between 1 and %d\n", num_tasks, MAX_TASKS); fclose(fp); return 0; }
    printf("Reading %d tasks...\n", num_tasks);
    for (int i = 0; i < num_tasks; ++i) {
        tasks[i].id = i;
        if (fscanf(fp, "%d %d %d %d", &tasks[i].phase, &tasks[i].period, &tasks[i].wcet, &tasks[i].deadline) != 4) { fprintf(stderr, "Error reading task %d parameters from %s\n", i + 1, filename); fclose(fp); return 0; }
        printf("  Task %d: Phase=%d, Period=%d, WCET=%d, Deadline=%d\n", i + 1, tasks[i].phase, tasks[i].period, tasks[i].wcet, tasks[i].deadline);
        tasks[i].num_actual_times = 0;
        if (tasks[i].period <= 0 || tasks[i].wcet <= 0 || tasks[i].deadline <= 0 || tasks[i].phase < 0) { fprintf(stderr, "Error: Invalid task parameters for task %d (WCET/Deadline/Period must be > 0, Phase >= 0)\n", i+1); fclose(fp); return 0; }
        if (tasks[i].wcet > tasks[i].deadline) fprintf(stderr, "Warning: WCET (%d) > Deadline (%d) for Task %d. May be unschedulable.\n", tasks[i].wcet, tasks[i].deadline, i+1);
        if (tasks[i].deadline > tasks[i].period) fprintf(stderr, "Warning: Deadline (%d) > Period (%d) for Task %d.\n", tasks[i].deadline, tasks[i].period, i+1);
    } fclose(fp); return 1;
}
int read_actual_times(const char *filename) { 
    FILE *fp = fopen(filename, "r"); if (!fp) { perror("Warning: Cannot open actual_execution_time.txt. Using WCET for all instances"); for (int i = 0; i < num_tasks; ++i) tasks[i].num_actual_times = 0; return 0; }
    printf("Reading actual execution times...\n");
    for (int i = 0; i < num_tasks; ++i) {
        tasks[i].num_actual_times = 0; double actual_time; char line[256]; if (!fgets(line, sizeof(line), fp)) { fprintf(stderr, "Error: Not enough lines in %s for task %d actual times\n", filename, i + 1); fclose(fp); for(int j=i; j<num_tasks; ++j) tasks[j].num_actual_times = 0; return 0; }
        char *token = strtok(line, " \t\n\r");
        while (token != NULL && tasks[i].num_actual_times < MAX_ACTUAL_TIMES) {
            if (sscanf(token, "%lf", &actual_time) == 1) {
                if (actual_time <= TIME_PRECISION ) { fprintf(stderr, "Warning: Non-positive actual execution time (%.2f) read for task %d. Using WCET (%d) for this entry.\n", actual_time, i + 1, tasks[i].wcet); tasks[i].actual_et[tasks[i].num_actual_times++] = (double)tasks[i].wcet; }
                else if (actual_time > (double)tasks[i].wcet + TIME_PRECISION) { fprintf(stderr, "Warning: Actual ET (%.2f) > WCET (%d) for task %d. Clamping to WCET.\n", actual_time, tasks[i].wcet, i+1); tasks[i].actual_et[tasks[i].num_actual_times++] = (double)tasks[i].wcet; }
                else tasks[i].actual_et[tasks[i].num_actual_times++] = actual_time;
            } else fprintf(stderr, "Warning: Invalid format for actual execution time for task %d: '%s'. Skipping token.\n", i + 1, token);
            token = strtok(NULL, " \t\n\r");
        }
        printf("  Task %d: Read %d actual times: ", i + 1, tasks[i].num_actual_times); for(int k=0; k < tasks[i].num_actual_times; ++k) printf("%.2f ", tasks[i].actual_et[k]); printf("\n");
        if (tasks[i].num_actual_times == 0) printf("    -> No valid actual times found/read for Task %d, will use WCET.\n", i+1);
    } fclose(fp); return 1;
}
void write_schedule(const char *filename) { 
    FILE *fp = fopen(filename, "w"); if (!fp) { perror("Error opening schedule output file"); return; }
    int time_w = 8, event_w = 14, taskid_w = 6, jobid_w = 8, freq_w = 9, details_w = 50;
    fprintf(fp, "%-*s %-*s %-*s %-*s %*s %-*s\n", time_w, "Time", event_w, "Event", taskid_w, "TaskID", jobid_w, "JobID", freq_w, "Frequency", details_w, "Details");
    for(int i=0; i<time_w; ++i) fprintf(fp, "-"); fprintf(fp, " "); for(int i=0; i<event_w; ++i) fprintf(fp, "-"); fprintf(fp, " "); for(int i=0; i<taskid_w; ++i) fprintf(fp, "-"); fprintf(fp, " "); for(int i=0; i<jobid_w; ++i) fprintf(fp, "-"); fprintf(fp, " "); for(int i=0; i<freq_w; ++i) fprintf(fp, "-"); fprintf(fp, " "); for(int i=0; i<details_w; ++i) fprintf(fp, "-"); fprintf(fp, "\n");
    for (int i = 0; i < event_log_count; ++i) {
        char task_id_str[7], job_id_str[9]; int taskId = schedule_log[i].taskId, instanceNum = -1, globalJobId = schedule_log[i].jobId;
        if (taskId != -1) snprintf(task_id_str, sizeof(task_id_str), "%d", taskId + 1); else snprintf(task_id_str, sizeof(task_id_str), "-");
        if (globalJobId != -1 && globalJobId < job_count) { instanceNum = jobs[globalJobId].instanceNum; if (jobs[globalJobId].taskId != taskId && taskId != -1) { /* Mismatch check */ } snprintf(job_id_str, sizeof(job_id_str), "T%d_%d", taskId + 1, instanceNum); } else { snprintf(job_id_str, sizeof(job_id_str), "-"); }
        fprintf(fp, "%-*.3f %-*s %-*s %-*s %*.2f %-*s\n", time_w, schedule_log[i].time, event_w, schedule_log[i].eventType, taskid_w, task_id_str, jobid_w, job_id_str, freq_w, schedule_log[i].frequency, details_w, schedule_log[i].details);
    } printf("Schedule log written to %s\n", filename); fclose(fp);
}


int compare_jobs_by_instance(const void *a, const void *b) {
    Job *jobA = *(Job **)a;
    Job *jobB = *(Job **)b;
    return (jobA->instanceNum - jobB->instanceNum);
}


void analyze_schedule(const char *filename) {
     FILE *fp = fopen(filename, "w"); if (!fp) { perror("Error opening analysis output file"); return; }
     fprintf(fp, "--- Schedule Analysis ---\n\n");
     fprintf(fp, "Hyperperiod: %ld\n", hyperperiod);
     fprintf(fp, "Total Jobs Created: %d\n", job_count);
     fprintf(fp, "Total Jobs Completed: %d\n\n", completed_job_count);

     int overall_deadline_misses = 0;

     // Arrays to store jitter stats per task
     double task_min_rt[MAX_TASKS];
     double task_max_rt[MAX_TASKS];
     double task_max_abs_jitter[MAX_TASKS];
     double task_max_rel_jitter[MAX_TASKS];
     int task_completed_count[MAX_TASKS];

     for (int i = 0; i < num_tasks; ++i) {
        
         task_min_rt[i] = DBL_MAX;
         task_max_rt[i] = -1.0; 
         task_max_abs_jitter[i] = 0.0;
         task_max_rel_jitter[i] = 0.0;
         task_completed_count[i] = 0;

         fprintf(fp, "Task %d Analysis (Period=%d, WCET=%d, Deadline=%d):\n",
                 tasks[i].id + 1, tasks[i].period, tasks[i].wcet, tasks[i].deadline);

         
         Job *task_completed_jobs[MAX_INSTANCES];
         int task_job_count_completed = 0; 
         for(int j=0; j < completed_job_count; ++j) {
             if (completed_jobs[j]->taskId == i) {
                 if (task_job_count_completed < MAX_INSTANCES) {
                    task_completed_jobs[task_job_count_completed++] = completed_jobs[j];
                 } else {
                    fprintf(stderr, "Warning: Exceeded MAX_INSTANCES for task %d analysis buffer.\n", i+1);
                    break;
                 }
             }
         }
         
         task_completed_count[i] = task_job_count_completed;

         
         qsort(task_completed_jobs, task_job_count_completed, sizeof(Job *), compare_jobs_by_instance);

         
         double total_response_time = 0, total_waiting = 0;
         double previous_response_time = -1.0; 
         int task_deadline_misses_completed = 0;

         fprintf(fp, "  %-6s %-8s %-8s %-8s %-10s %-10s %-8s %-8s %-10s %s\n",
                 "Job", "Arrival", "Start", "Finish", "ActualExec", "TotalExec", "RespTime", "Wait", "Deadline", "Missed?");

         for (int j = 0; j < task_job_count_completed; ++j) {
             Job *job = task_completed_jobs[j];
             job->responseTime = job->completionTime - job->arrivalTime;
             double waiting = fmax(0.0, job->responseTime - job->totalExecutionTime);

             total_response_time += job->responseTime;
             total_waiting += waiting;

          
             if (job->responseTime < task_min_rt[i]) {
                 task_min_rt[i] = job->responseTime;
             }
             if (job->responseTime > task_max_rt[i]) {
                 task_max_rt[i] = job->responseTime;
             }

         
             if (previous_response_time >= 0.0) { 
                 double absoluteJitter = fabs(job->responseTime - previous_response_time);
                 if (absoluteJitter > task_max_abs_jitter[i]) {
                     task_max_abs_jitter[i] = absoluteJitter;
                 }
               
                 if (tasks[i].period > TIME_PRECISION) { 
                    double relativeJitter = absoluteJitter / (double)tasks[i].period;
                    if (relativeJitter > task_max_rel_jitter[i]) {
                        task_max_rel_jitter[i] = relativeJitter;
                    }
                 }
             }
             previous_response_time = job->responseTime; 

             
             char job_id_str[10]; snprintf(job_id_str, 10, "T%d_%d", i+1, job->instanceNum);
             fprintf(fp, "  %-6s %-8.3f %-8.3f %-8.3f %-10.2f %-10.3f %-8.3f %-8.3f %-10.3f",
                     job_id_str, job->arrivalTime, job->startTime, job->completionTime,
                     job->actual_et_work, job->totalExecutionTime, job->responseTime, waiting,
                     job->absoluteDeadline);

             //Check deadline miss
             if (job->completionTime > job->absoluteDeadline + TIME_PRECISION) {
                 fprintf(fp," -> YES (by %.3f)\n", job->completionTime - job->absoluteDeadline);
                 task_deadline_misses_completed++;
             } else {
                 fprintf(fp, " -> NO\n");
             }
         } 

        
         if (task_job_count_completed == 0) {
            task_min_rt[i] = 0.0; 
            task_max_rt[i] = 0.0;
         }


         //Calculate unfinished job stats for this task
         int task_job_count_unfinished = 0;
         int task_deadline_misses_unfinished = 0;
         for(int j=0; j<job_count; ++j) {
             if(jobs[j].taskId == i && jobs[j].state != COMPLETED) {
                 task_job_count_unfinished++;
                 if ((double)hyperperiod > jobs[j].absoluteDeadline + TIME_PRECISION) {
                     task_deadline_misses_unfinished++;
                 }
             }
         }

         int total_task_deadline_misses = task_deadline_misses_completed + task_deadline_misses_unfinished;
         overall_deadline_misses += total_task_deadline_misses;

      
         if (task_job_count_completed > 0 || task_job_count_unfinished > 0) {
              int total_task_jobs_created = 0;
              for(int j=0; j<job_count; ++j) if(jobs[j].taskId == i) total_task_jobs_created++;

              fprintf(fp, "\n  Summary Task %d:\n", i + 1);
              fprintf(fp, "    Jobs Created: %d (Completed: %d, Unfinished: %d)\n",
                      total_task_jobs_created, task_job_count_completed, task_job_count_unfinished);

              if (task_job_count_completed > 0) {
                   fprintf(fp, "    Avg Response Time (Completed)  : %.3f\n", total_response_time / task_job_count_completed);
                   fprintf(fp, "    Avg Waiting Time (Completed)   : %.3f\n", total_waiting / task_job_count_completed);
               
              } else {
                   fprintf(fp, "    Avg Response Time (Completed)  : N/A\n");
                   fprintf(fp, "    Avg Waiting Time (Completed)   : N/A\n");
              }
              fprintf(fp, "    Deadline Misses: %d (Completed Late: %d, Unfinished Past Deadline: %d)\n",
                      total_task_deadline_misses, task_deadline_misses_completed, task_deadline_misses_unfinished);
         } else {
             fprintf(fp, "\n  No jobs created or completed for this task.\n");
         }
         fprintf(fp, "\n"); 

     } 


   
     fprintf(fp, "--- Response Time Jitter Analysis (for Completed Jobs) ---\n");
     for (int i = 0; i < num_tasks; ++i) {
         if (task_completed_count[i] > 0) { 
             fprintf(fp, "Task %d: Min RT=%.3f, Max RT=%.3f, Max Abs Jitter=%.3f, Max Rel Jitter=%.3f (%d samples)\n",
                     i + 1,
                     task_min_rt[i],
                     task_max_rt[i],
                     task_max_abs_jitter[i],
                     task_max_rel_jitter[i],
                     task_completed_count[i]);
         } else {
              fprintf(fp, "Task %d: No completed jobs to analyze jitter.\n", i + 1);
         }
     }
     fprintf(fp, "\n"); 


     fprintf(fp, "--- Overall System Summary ---\n");
     fprintf(fp, "  Total Cache Impact Points (Task Switches): %d\n", total_cache_impact_points);
     fprintf(fp, "  Total System Preemptions               : %d\n", total_system_preemptions);
     fprintf(fp, "  Total Deadline Misses (All Tasks)      : %d\n", overall_deadline_misses);

     //Print Unfinished Jobs
     int unfinished_count = 0;
     fprintf(fp, "\n--- Unfinished Jobs at Hyperperiod End (t=%ld) ---\n", hyperperiod);
     int printed_unfinished_header = 0;
     for(int j=0; j<job_count; ++j) {
         if(jobs[j].state != COMPLETED) {
             if (!printed_unfinished_header) {
                 fprintf(fp, "  %-8s %-8s %-10s %-10s %-10s %-8s %s\n",
                         "Job", "Arrival", "Started?", "Rem ET", "Deadline", "State", "Deadline Passed?");
                 printed_unfinished_header = 1;
             }
             unfinished_count++;
             char job_id_str[10]; snprintf(job_id_str, 10, "T%d_%d", jobs[j].taskId+1, jobs[j].instanceNum);
             fprintf(fp, "  %-8s %-8.3f %-10.3f %-10.3f %-10.3f %-8s",
                    job_id_str, jobs[j].arrivalTime, (jobs[j].startTime >= 0 ? jobs[j].startTime : -1.0),
                    jobs[j].remaining_et_work, jobs[j].absoluteDeadline,
                    (jobs[j].state == READY ? "READY" : (jobs[j].state == RUNNING ? "RUNNING" : "UNKNOWN")));
             if ((double)hyperperiod > jobs[j].absoluteDeadline + TIME_PRECISION) {
                 fprintf(fp, " -> YES\n");
             } else {
                 fprintf(fp, " -> NO\n");
             }
         }
     }
     if (unfinished_count == 0) fprintf(fp, "  None\n");
     if (printed_unfinished_header) fprintf(fp, "  Total Unfinished Jobs: %d\n", unfinished_count);

     printf("Analysis report written to %s\n", filename);
     fclose(fp);
}


int main()
{
    if (!read_tasks("Input.txt")) return 1;

    if (num_tasks > 0)
    { 
        hyperperiod = tasks[0].period;
        for (int i = 1; i < num_tasks; ++i)
        { 
            hyperperiod = lcm(hyperperiod, tasks[i].period); 
            if (hyperperiod > 2000000 || hyperperiod <= 0)
                { 
                    fprintf(stderr, "ERROR: Hyperperiod (%ld) is excessively large or invalid. Check task periods.\n", hyperperiod);
                    return 1;
                } 
            } 
        }

    else 
    { 
        fprintf(stderr, "Error: No tasks defined.\n"); 
        return 1; 
    }

    read_actual_times("actual_execution_time.txt");
    double total_wcet_utilization = 0; double initial_phase0_util = 0;

    for(int i=0; i<num_tasks; ++i)
    { 
        total_wcet_utilization += (double)tasks[i].wcet / tasks[i].period; 
        if (tasks[i].phase == 0) 
        { 
            tasks[i].current_utilization_estimate = (double)tasks[i].wcet / tasks[i].period; initial_phase0_util += tasks[i].current_utilization_estimate; 
        } 
        else 
        tasks[i].current_utilization_estimate = 0.0;
    }

    printf("\nTotal WCET Utilization: %.3f\n", total_wcet_utilization);

    if (total_wcet_utilization > 1.0) printf("Warning: Total WCET utilization > 1. The system is likely overloaded based on WCETs.\n"); 
    else printf("Info: Total WCET utilization <= 1. System might be schedulable based on WCET.\n");

    current_frequency = available_frequencies[num_frequencies - 1];

    for (int i = 0; i < num_frequencies; ++i)
    { 
        if (initial_phase0_util <= available_frequencies[i] + TIME_PRECISION)
        { 
            current_frequency = available_frequencies[i];
            break; 
        } 
    }

    printf("\nStarting CC-EDF + DPS Simulation (Hyperperiod: %ld, Shutdown Threshold: %.1f)\n", hyperperiod, SHUTDOWN_THRESHOLD);
    printf("Initial Frequency (based on Phase 0 WCET Util %.3f): %.2f\n", initial_phase0_util, current_frequency);
    printf("Available frequencies: "); for(int i=0; i<num_frequencies; ++i) printf("%.2f ", available_frequencies[i]); 
    printf("\n\n");

    run_scheduler();
    write_schedule("schedule_output_ccedf_dps.txt");
    analyze_schedule("analysis_output_ccedf_dps.txt");
    
    return 0;
}