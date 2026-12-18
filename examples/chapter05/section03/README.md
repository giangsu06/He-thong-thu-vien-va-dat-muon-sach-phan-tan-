# EduSubmit gRPC

Solution minh hoa gRPC, REST va server streaming cho bai tap chuong 5.

## Chay

```powershell
dotnet restore examples/chapter05/section03/GrpcSubmissionSystem.slnx

dotnet run --project examples/chapter05/section03/src/Grading.GrpcService --urls http://localhost:5101
dotnet run --project examples/chapter05/section03/src/Submission.Api --urls http://localhost:5100
```

## Thu REST

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:5100/api/submissions -ContentType "application/json" -Body '{"assignmentId":1,"studentId":"SV001","answerText":"gRPC dung hop dong .proto de tao client stub va server stub."}'
Invoke-RestMethod -Uri http://localhost:5100/api/submissions/SV001/history
Invoke-RestMethod -Method Post -Uri http://localhost:5100/api/grading -ContentType "application/json" -Body '{"assignmentId":1,"studentId":"SV001","answerText":"gRPC dung hop dong .proto de tao client stub va server stub."}'
Invoke-RestMethod -Uri http://localhost:5100/api/benchmark?calls=100
```

## Thanh phan da bo sung

- `GradeSubmission`: unary RPC cham bai nop.
- `GetSubmissionHistory`: unary RPC lay lich su theo sinh vien.
- `WatchSubmissions`: server streaming tra cac lan cham da luu.
- `/api/grading`: REST endpoint rieng de so sanh voi gRPC.
- `notification.proto`: hop dong dich vu thong bao voi unary va server streaming.
