using System.Net;
using System.Net.Http.Json;

var apiBaseUrl = args.Length > 0
    ? args[0]
    : "http://localhost:5000";

using var http = new HttpClient
{
    BaseAddress = new Uri(apiBaseUrl)
};

try
{
    var assignments = await http.GetFromJsonAsync<List<AssignmentDto>>(
        "/api/assignments"
    );

    Console.WriteLine("Danh sach bai tap dang mo:");
    foreach (var assignment in assignments ?? [])
    {
        Console.WriteLine($"- {assignment.Id}: {assignment.Title}");
    }

    var selectedAssignmentId = assignments?.FirstOrDefault()?.Id ?? 1;

    var detailResponse = await http.GetAsync(
        $"/api/assignments/{selectedAssignmentId}"
    );

    if (!detailResponse.IsSuccessStatusCode)
    {
        await PrintApiErrorAsync(detailResponse);
        return;
    }

    var selectedAssignment =
        await detailResponse.Content.ReadFromJsonAsync<AssignmentDto>();
    Console.WriteLine();
    Console.WriteLine($"Bai tap da chon: {selectedAssignment?.Title}");
    Console.WriteLine($"Mo ta: {selectedAssignment?.Description}");

    var createRequest = new CreateSubmissionRequest(
        "SV001",
        "https://example.com/sv001/rest-api"
    );
    var createResponse = await http.PostAsJsonAsync(
        $"/api/assignments/{selectedAssignmentId}/submissions",
        createRequest
    );

    if (createResponse.StatusCode != HttpStatusCode.Created)
    {
        await PrintApiErrorAsync(createResponse);
        return;
    }

    var createdSubmission =
        await createResponse.Content.ReadFromJsonAsync<SubmissionDto>();

    Console.WriteLine();
    Console.WriteLine($"Da tao luot nop: {createdSubmission?.Id}");
    Console.WriteLine($"Trang thai ban dau: {createdSubmission?.Status}");

    var detail = await http.GetFromJsonAsync<SubmissionDto>(
        $"/api/submissions/{createdSubmission?.Id}"
    );
    Console.WriteLine(
        $"Doc lai luot nop: {detail?.StudentCode} - {detail?.RepositoryUrl}"
    );

    var invalidResponse = await http.PostAsJsonAsync(
        $"/api/assignments/{selectedAssignmentId}/submissions",
        new CreateSubmissionRequest("", "")
    );
    Console.WriteLine();
    Console.WriteLine(
        $"Thu gui yeu cau loi: {(int)invalidResponse.StatusCode} " +
        $"{invalidResponse.StatusCode}"
    );
    await PrintApiErrorAsync(invalidResponse);
}
catch (HttpRequestException)
{
    Console.WriteLine(
        $"Khong the ket noi den API tai {apiBaseUrl}. " +
        "Hay chay Submission.Api truoc."
    );
}

static async Task PrintApiErrorAsync(HttpResponseMessage response)
{
    var error = await response.Content.ReadFromJsonAsync<ApiError>();
    if (error is not null)
    {
        Console.WriteLine($"{error.Code}: {error.Message}");
    }
    else
    {
        Console.WriteLine($"{(int)response.StatusCode}: {response.StatusCode}");
    }
}

record AssignmentDto(int Id, string Title, string Description, bool IsOpen);
record CreateSubmissionRequest(string StudentCode, string RepositoryUrl);
record SubmissionDto(
    Guid Id,
    int AssignmentId,
    string StudentCode,
    string RepositoryUrl,
    string Status,
    DateTimeOffset ReceivedAt
);
record ApiError(string Code, string Message);
