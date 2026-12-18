# Chuong 2 - RESTful Client Server

Vi du nay xay dung API cho hai tai nguyen `assignment` va `submission`,
keo theo mot console client su dung `HttpClient`.

## Build

```bash
dotnet build examples/chapter02/section03/RestfulClientServer.slnx
```

## Chay API

```bash
dotnet run --project examples/chapter02/section03/src/Submission.Api --urls http://localhost:5000
```

## Chay client

```bash
dotnet run --project examples/chapter02/section03/src/Submission.Client -- http://localhost:5000
```

Client se lay danh sach bai tap, doc chi tiet bai tap dau tien, tao mot luot
nop, doc lai luot nop vua tao va gui mot yeu cau sai de quan sat `400 BadRequest`.
