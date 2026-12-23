#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <dirent.h>
#include <fcntl.h>
#include <errno.h>
#include <pthread.h>
#include <string.h>
#include <unistd.h>

#define BUFFER_SIZE 8192
#define SUCCESS 0
#define FAILURE -1

typedef struct {
    char *src;
    char *dst;
} Task;

typedef struct {
    pthread_t *threads;
    size_t count;
    size_t capacity;
} ThreadList;

char *make_path(const char *dir, const char *name) {
    size_t size = (strlen(dir) + strlen(name) + strlen("/") + 1) * sizeof(char);

    char *path = malloc(size);
    if (path == NULL) {
        perror("make_path: malloc");
        return NULL;
    }

    snprintf(path, size, "%s/%s", dir, name);
    return path;
}

void free_task(Task *task) {
    if (task == NULL) {
        return;
    }

    free(task->src);
    free(task->dst);
    free(task);
}

Task *create_task(char *src, char *dst) {
    Task *task = malloc(sizeof(Task));
    if (task == NULL) {
        perror("create_task: malloc");
        free(src);
        free(dst);
        return NULL;
    }

    task->src = src;
    task->dst = dst;

    return task;
}

int open_retry(const char *path, int flags, mode_t mode) {
    int fd;

    for (;;) {
        fd = open(path, flags, mode);
        if (fd >= 0) {
            return fd;
        }

        if (errno == EINTR) {
            continue;
        }

        if (errno == EMFILE) {
            sleep(1);
            continue;
        }

        perror(path);
        return FAILURE;
    }
}

DIR *opendir_retry(const char *path) {
    DIR *dir;

    for (;;) {
        dir = opendir(path);
        if (dir != NULL)
            return dir;

        if (errno == EINTR) {
            continue;
        }

        if (errno == EMFILE) {
            sleep(1);
            continue;
        }

        perror(path);
        return NULL;
    }
}

int add_thread(ThreadList *list, pthread_t tid) {
    size_t new_capacity;
    if (list->count == list->capacity) {
        if (list->capacity == 0) {
            new_capacity = 16;
        }
        else {
            new_capacity = list->capacity * 2;
        }

        pthread_t *tmp = malloc(new_capacity * sizeof(pthread_t));
        if (tmp == NULL) {
            perror("add_thread: malloc");
            return FAILURE;
        }

        for (size_t i = 0; i < list->count; i++)
            tmp[i] = list->threads[i];

        free(list->threads);

        list->threads = tmp;
        list->capacity = new_capacity;
    }
    list->threads[list->count++] = tid;
    return SUCCESS;
}

size_t dirent_buf_size(const char *dir_path) {
    long name_max;
    errno = 0;

    name_max = pathconf(dir_path, _PC_NAME_MAX);
    if (name_max == -1) {
        if (errno != 0) {
            perror("pathconf");
            return 0;
        }
        name_max = 255;
    }

    return sizeof(struct dirent) + (size_t)name_max + 1;
}

void *copy_file(void *arg) {
    Task *task = arg;
    int err;
    struct stat st;
    int src_fd = -1;
    int dst_fd = -1;
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
    ssize_t total_written;
    ssize_t bytes_written;
    
    err = stat(task->src, &st);
    if (err != SUCCESS) {
        perror("copy_file: stat");
        goto cleanup;
    }

    src_fd = open_retry(task->src, O_RDONLY, 0);
    if (src_fd == FAILURE) {
        goto cleanup;
    }

    dst_fd = open_retry(task->dst, O_WRONLY | O_CREAT | O_TRUNC, st.st_mode & 0777);
    if (dst_fd == FAILURE) {
        goto cleanup;
    }
    
    for (;;) {
        bytes_read = read(src_fd, buffer, sizeof(buffer));

        if (bytes_read == 0) {
            break;
        }

        if (bytes_read == FAILURE) {
            if (errno == EINTR) {
                continue;
            }

            perror(task->src);
            break;
        }

        total_written = 0;

        while (total_written < bytes_read) {
            bytes_written = write(dst_fd, buffer + total_written, bytes_read - total_written);

            if (bytes_written > 0) {
                total_written += bytes_written;
            }
            else {
                if (errno == EINTR) {
                    continue;
                }
                perror(task->dst);
                goto cleanup;
            }
        }
    }

cleanup:
    if (src_fd >= 0) {
        close(src_fd);
    }

    if (dst_fd >= 0) {
        close(dst_fd);
    }

    free_task(task);

    return NULL;
}


void *copy_dir(void *arg) {
    int err;
    Task *task = arg;
    DIR *dir = NULL;
    struct dirent *entry = NULL;
    struct dirent *result = NULL;
    ThreadList list = {0};
    struct stat st;
    struct stat dst_st;
    char *src_path;
    char *dst_path;
    Task *child;
    pthread_t tid;
    size_t buf_size;

    dir = opendir_retry(task->src);
    if (dir == NULL) {
        goto cleanup;
    }

    buf_size = dirent_buf_size(task->src);
    if (buf_size == 0) {
        goto cleanup;
    }

    entry = malloc(buf_size);
    if (entry == NULL) {
        perror("copy_dir: malloc");
        goto cleanup;
    }

    for (;;) {
        err = readdir_r(dir, entry, &result);
        if (err != 0) {
            errno = err;
            perror("copy_dir: readdir_r");
            break;
        }
        if (result == NULL) {
            break;
        }

        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }

        src_path = make_path(task->src, entry->d_name);
        dst_path = make_path(task->dst, entry->d_name);

        if (src_path == NULL || dst_path == NULL) {
            free(src_path);
            free(dst_path);
            continue;
        }

        err = lstat(src_path, &st); 
        if (err != SUCCESS) {
            perror(src_path);
            free(src_path);
            free(dst_path);
            continue;
        }

        if (S_ISLNK(st.st_mode)) {
            free(src_path);
            free(dst_path);
            continue;
        }

        if (!S_ISDIR(st.st_mode) && !S_ISREG(st.st_mode)) {
            free(src_path);
            free(dst_path);
            continue;
        }

        child = create_task(src_path, dst_path);
        if (child == NULL) {
            continue;
        }

        if (S_ISDIR(st.st_mode)) {
            err = mkdir(child->dst, st.st_mode & 0777);
            if (err != SUCCESS) {
                if (errno != EEXIST) {
                    perror("copy_dir: mkdir");
                    free_task(child);
                    continue;
                }

                err = stat(child->dst, &dst_st);
                if (err != SUCCESS || !S_ISDIR(dst_st.st_mode)) {
                    fprintf(stderr, "Target is not a directory: %s\n", child->dst);
                    free_task(child);
                    continue;
                }
            }

            err = pthread_create(&tid, NULL, copy_dir, child);
            if (err != SUCCESS) {
                perror("copy_dir: pthread_create");
                copy_dir(child);
                continue;
            }
        }
        else {
            err = pthread_create(&tid, NULL, copy_file, child);
            if (err != SUCCESS) {
                perror("copy_dir: pthread_create");
                copy_file(child);
                continue;
            }
        }
        err = add_thread(&list, tid);
        if (err != SUCCESS) {
            pthread_join(tid, NULL);
        }
    }

cleanup:
    free(entry);
    if (dir != NULL) {
        closedir(dir);
    }

    for (size_t i = 0; i < list.count; i++) {
        pthread_join(list.threads[i], NULL);
    }

    free(list.threads);
    free_task(task);

    return NULL;
}


int main(int argc, char **argv) {
    if (argc != 3) {
        printf("Usage: %s <source_directory> <target_directory>\n", argv[0]);
        return EXIT_FAILURE;
    }

    struct stat st;
    int err;

    err = stat(argv[1], &st);
    if (err != SUCCESS) {
        perror("main: stat");
        return EXIT_FAILURE;
    }

    if (!S_ISDIR(st.st_mode)) {
        fprintf(stderr, "Source is not a directory: %s\n", argv[1]);
        return EXIT_FAILURE;
    }

    err = mkdir(argv[2], st.st_mode & 0777);
    if (err != SUCCESS) {
        perror("main: mkdir");
        return EXIT_FAILURE;
    }

    char *src_dir_path = strdup(argv[1]);
    char *dst_dir_path = strdup(argv[2]);

    if (src_dir_path == NULL || dst_dir_path == NULL) {
        perror("main: strdup");
        free(src_dir_path);
        free(dst_dir_path);
        return EXIT_FAILURE;
    }

    Task *root = create_task(src_dir_path, dst_dir_path);
    if (root == NULL) {
        return EXIT_FAILURE;
    }

    copy_dir(root);

    return EXIT_SUCCESS;
}