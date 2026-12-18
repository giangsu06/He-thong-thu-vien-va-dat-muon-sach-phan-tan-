using EduSubmit.Grpc;
using Grpc.Net.Client;
using Grpc.Core;
using System.Diagnostics;
using System.Text;

var builder = WebApplication.CreateBuilder(args);
var gradingUrl = builder.Configuration["GRADING_GRPC_URL"] ?? "http://localhost:5101";

builder.Services.AddHttpClient();
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(gradingUrl));
builder.Services.AddSingleton(provider =>
    new GradingService.GradingServiceClient(
        provider.GetRequiredService<GrpcChannel>()));

var app = builder.Build();

app.MapPost("/api/submissions", async (
    SubmitAssignmentRequest request,
    GradingService.GradingServiceClient gradingClient,
    HttpContext httpContext) =>
{
    if (string.IsNullOrWhiteSpace(request.StudentId) ||
        string.IsNullOrWhiteSpace(request.AnswerText))
    {
        return Results.BadRequest(new { error = "studentId va answerText khong duoc rong." });
    }

    var submission = new StoredSubmission(
        1001,
        request.AssignmentId,
        request.StudentId.Trim(),
        request.AnswerText.Trim());

    GradeSubmissionReply gradingReply;
    try
    {
        gradingReply = await gradingClient.GradeSubmissionAsync(
            new GradeSubmissionRequest
            {
                SubmissionId = submission.SubmissionId,
                AssignmentId = submission.AssignmentId,
                StudentId = submission.StudentId,
                AnswerText = submission.AnswerText
            },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: httpContext.RequestAborted);
    }
    catch (RpcException ex)
    {
        return MapGrpcError(ex);
    }

    return Results.Ok(new SubmissionResult(
        submission.SubmissionId,
        gradingReply.Score,
        gradingReply.Feedback,
        gradingReply.Grader));
});

app.MapGet("/api/submissions/{studentId}/history", async (
    string studentId,
    GradingService.GradingServiceClient gradingClient,
    HttpContext httpContext) =>
{
    try
    {
        var reply = await gradingClient.GetSubmissionHistoryAsync(
            new SubmissionHistoryRequest { StudentId = studentId.Trim() },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: httpContext.RequestAborted);
        return Results.Ok(reply.Submissions);
    }
    catch (RpcException ex)
    {
        return MapGrpcError(ex);
    }
});

app.MapPost("/api/grading", (
    SubmitAssignmentRequest request) =>
{
    var normalizedAnswer = request.AnswerText?.Trim() ?? "";
    var score = normalizedAnswer.Length switch
    {
        >= 80 => 10,
        >= 40 => 8,
        >= 12 => 6,
        _ => 3
    };
    return Results.Ok(new
    {
        submissionId = 1001,
        score,
        feedback = score >= 8
            ? "Bai nop co cau tra loi ro rang, du thong tin chinh."
            : "Bai nop can bo sung lap luan va vi du cu the hon.",
        grader = "Submission.Api REST"
    });
});

app.MapGet("/api/benchmark", async (
        int calls,
        IHttpClientFactory httpClientFactory,
        GradingService.GradingServiceClient gradingClient) =>
    {
        calls = Math.Clamp(calls <= 0 ? 100 : calls, 1, 1000);
        var json = """{"assignmentId":1,"studentId":"SV001","answerText":"gRPC va REST benchmark"}""";
        var httpClient = httpClientFactory.CreateClient();

        var restStart = Stopwatch.GetTimestamp();
        long restBytes = 0;
        for (var i = 0; i < calls; i++)
        {
            using var content = new StringContent(json, Encoding.UTF8, "application/json");
            using var response = await httpClient.PostAsync("http://localhost:5100/api/grading", content);
            restBytes += (await response.Content.ReadAsByteArrayAsync()).Length;
        }
        var restElapsed = Stopwatch.GetElapsedTime(restStart);

        var grpcStart = Stopwatch.GetTimestamp();
        long grpcBytes = 0;
        for (var i = 0; i < calls; i++)
        {
            var reply = await gradingClient.GradeSubmissionAsync(new GradeSubmissionRequest
            {
                SubmissionId = i + 1,
                AssignmentId = 1,
                StudentId = "SV001",
                AnswerText = "gRPC va REST benchmark"
            });
            grpcBytes += reply.CalculateSize();
        }
        var grpcElapsed = Stopwatch.GetElapsedTime(grpcStart);

        return Results.Ok(new
        {
            calls,
            rest = new { elapsedMilliseconds = restElapsed.TotalMilliseconds, responseBytes = restBytes },
            grpc = new { elapsedMilliseconds = grpcElapsed.TotalMilliseconds, protobufBytes = grpcBytes }
        });
});

app.Run();

static IResult MapGrpcError(RpcException ex)
{
    return ex.StatusCode switch
    {
        StatusCode.InvalidArgument => Results.BadRequest(new { error = ex.Status.Detail }),
        StatusCode.NotFound => Results.NotFound(new { error = ex.Status.Detail }),
        StatusCode.DeadlineExceeded => Results.Json(
            new { error = "Goi gRPC vuot qua deadline." },
            statusCode: 504),
        StatusCode.Cancelled => Results.Json(
            new { error = "Yeu cau da bi huy." },
            statusCode: 499),
        _ => Results.Json(
            new { error = "Dich vu cham bai khong kha dung.", detail = ex.Status.Detail },
            statusCode: 502)
    };
}

public sealed record SubmitAssignmentRequest(int AssignmentId, string StudentId, string AnswerText);
public sealed record StoredSubmission(int SubmissionId, int AssignmentId, string StudentId, string AnswerText);
public sealed record SubmissionResult(int SubmissionId, int Score, string Feedback, string Grader);
