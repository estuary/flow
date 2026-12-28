// A RocksDB Env which delegates to the default Env, and then records each
// operation that succeeded. It's the counterpart of `hooked_env.cpp` of
// go/gazette/consumer/store-rocksdb.

#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <utility>

#include <rocksdb/env.h>

using rocksdb::DataVerificationInfo;
using rocksdb::Env;
using rocksdb::EnvOptions;
using rocksdb::EnvWrapper;
using rocksdb::Slice;
using rocksdb::Status;
using rocksdb::WritableFile;
using rocksdb::WritableFileWrapper;

// Implemented by `env.rs`. Each returns null, or an error which is freed here.
extern "C" {
void recorder_release(const void* recorder);
char* recorder_create(const void* recorder, const char* name, size_t name_len, int64_t* fnode);
char* recorder_write(const void* recorder, int64_t fnode, uint64_t offset, const char* data, size_t data_len);
char* recorder_link(const void* recorder, const char* src, size_t src_len, const char* target, size_t target_len);
char* recorder_rename(const void* recorder, const char* src, size_t src_len, const char* target, size_t target_len);
char* recorder_remove(const void* recorder, const char* name, size_t name_len);
char* recorder_sync(const void* recorder);
}

namespace {

Status into_status(char* error) {
  if (error == nullptr) {
    return Status::OK();
  }
  Status status = Status::IOError(error);
  std::free(error);
  return status;
}

Status unsupported(const char* operation) {
  return Status::NotSupported(operation, "can't be recorded to a recovery log");
}

class RecordedFile : public WritableFileWrapper {
 public:
  RecordedFile(const void* recorder, int64_t fnode, std::unique_ptr<WritableFile> file)
      : WritableFileWrapper(file.get()), recorder_(recorder), fnode_(fnode), file_(std::move(file)) {}

  Status Append(const Slice& data) override {
    Status status = WritableFileWrapper::Append(data);
    if (status.ok()) {
      status = into_status(recorder_write(recorder_, fnode_, offset_, data.data(), data.size()));
      offset_ += data.size();
    }
    return status;
  }
  // The checksum of `data` is dropped, as the wrapped file has no use for it.
  Status Append(const Slice& data, const DataVerificationInfo&) override { return Append(data); }
  Status PositionedAppend(const Slice&, uint64_t) override { return unsupported("PositionedAppend"); }
  Status PositionedAppend(const Slice&, uint64_t, const DataVerificationInfo&) override {
    return unsupported("PositionedAppend");
  }
  Status Truncate(uint64_t) override { return unsupported("Truncate"); }

  Status Sync() override { return sync(WritableFileWrapper::Sync()); }
  Status Fsync() override { return sync(WritableFileWrapper::Fsync()); }
  Status RangeSync(uint64_t offset, uint64_t nbytes) override {
    return sync(WritableFileWrapper::RangeSync(offset, nbytes));
  }

 private:
  Status sync(Status status) {
    return status.ok() ? into_status(recorder_sync(recorder_)) : status;
  }

  const void* recorder_;
  int64_t fnode_;
  uint64_t offset_ = 0;
  std::unique_ptr<WritableFile> file_;
};

class RecordedEnv : public EnvWrapper {
 public:
  explicit RecordedEnv(const void* recorder) : EnvWrapper(Env::Default()), recorder_(recorder) {}
  ~RecordedEnv() override { recorder_release(recorder_); }

  Status NewWritableFile(const std::string& name, std::unique_ptr<WritableFile>* file,
                         const EnvOptions& options) override {
    Status status = EnvWrapper::NewWritableFile(name, file, options);
    if (!status.ok()) {
      return status;
    }
    int64_t fnode = 0;
    status = into_status(recorder_create(recorder_, name.data(), name.size(), &fnode));
    if (status.ok()) {
      file->reset(new RecordedFile(recorder_, fnode, std::move(*file)));
    }
    return status;
  }
  Status LinkFile(const std::string& src, const std::string& target) override {
    Status status = EnvWrapper::LinkFile(src, target);
    return status.ok() ? into_status(recorder_link(recorder_, src.data(), src.size(), target.data(), target.size()))
                       : status;
  }
  Status RenameFile(const std::string& src, const std::string& target) override {
    Status status = EnvWrapper::RenameFile(src, target);
    return status.ok() ? into_status(recorder_rename(recorder_, src.data(), src.size(), target.data(), target.size()))
                       : status;
  }
  Status DeleteFile(const std::string& name) override {
    Status status = EnvWrapper::DeleteFile(name);
    return status.ok() ? into_status(recorder_remove(recorder_, name.data(), name.size())) : status;
  }

  Status ReopenWritableFile(const std::string&, std::unique_ptr<WritableFile>*, const EnvOptions&) override {
    return unsupported("ReopenWritableFile");
  }
  Status ReuseWritableFile(const std::string&, const std::string&, std::unique_ptr<WritableFile>*,
                           const EnvOptions&) override {
    return unsupported("ReuseWritableFile");
  }
  Status NewRandomRWFile(const std::string&, std::unique_ptr<rocksdb::RandomRWFile>*, const EnvOptions&) override {
    return unsupported("NewRandomRWFile");
  }
  Status NewMemoryMappedFileBuffer(const std::string&, std::unique_ptr<rocksdb::MemoryMappedFileBuffer>*) override {
    return unsupported("NewMemoryMappedFileBuffer");
  }
  Status Truncate(const std::string&, size_t) override { return unsupported("Truncate"); }
  Status DeleteDir(const std::string&) override { return unsupported("DeleteDir"); }

 private:
  const void* recorder_;
};

}  // namespace

extern "C" {

// Matches the definition private to RocksDB's db/c.cc.
struct rocksdb_env_t {
  Env* rep;
  bool is_default;
};

rocksdb_env_t* recorder_new_env(const void* recorder) {
  return new rocksdb_env_t{new RecordedEnv(recorder), false};
}

}  // extern "C"
