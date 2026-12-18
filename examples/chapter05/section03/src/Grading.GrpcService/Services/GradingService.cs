using System.Collections.Concurrent;
using EduSubmit.Grpc;
using Grpc.Core;

namespace Grading.GrpcService.Services;

public sealed class GradingService : EduSubmit.Grpc.GradingService.GradingServiceBase
{
    private static readonly ConcurrentDictionary<string, ConcurrentQueue<GradeSubmissionReply>> History = new();

    public override Task<GradeSubmissionReply> GradeSubmission(
        GradeSubmissionRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.StudentId))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "student_id khong duoc rong."));
        }
        if (string.IsNullOrWhiteSpace(request.AnswerText))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "answer_text khong duoc rong."));
        }
        context.CancellationToken.ThrowIfCancellationRequested();

        var normalizedAnswer = request.AnswerText.Trim();
        var score = normalizedAnswer.Length switch
        {
            >= 80 => 10,
            >= 40 => 8,
            >= 12 => 6,
            _ => 3
        };
        var feedback = score >= 8
            ? "Bai nop co cau tra loi ro rang, du thong tin chinh."
            : "Bai nop can bo sung lap luan va vi du cu the hon.";
        var reply = new GradeSubmissionReply
        {
            SubmissionId = request.SubmissionId,
            Score = score,
            Feedback = feedback,
            Grader = "Grading.GrpcService"
        };

        var studentHistory = History.GetOrAdd(
            request.StudentId,
            _ => new ConcurrentQueue<GradeSubmissionReply>());
        studentHistory.Enqueue(reply);
        return Task.FromResult(reply);
    }

    public override Task<SubmissionHistoryReply> GetSubmissionHistory(
        SubmissionHistoryRequest request,
        ServerCallContext context)
    {
        var reply = new SubmissionHistoryReply();
        if (History.TryGetValue(request.StudentId.Trim(), out var history))
        {
            foreach (var submission in history)
            {
                reply.Submissions.Add(submission);
            }
        }
        return Task.FromResult(reply);
    }

    public override async Task WatchSubmissions(
        WatchSubmissionsRequest request,
        IServerStreamWriter<GradeSubmissionReply> responseStream,
        ServerCallContext context)
    {
        if (History.TryGetValue(request.StudentId.Trim(), out var history))
        {
            foreach (var submission in history)
            {
                await responseStream.WriteAsync(submission);
            }
        }
        await Task.CompletedTask;
    }
}
