namespace Akka.Durable;

/// <summary>Why recorded work ended without an acknowledgement.</summary>
public enum WorkGiveUpReason
{
    /// <summary>The work's <c>@while</c> guard returned false.</summary>
    GuardRejected,

    /// <summary>The time for another try was later than <c>notAfter</c>.</summary>
    DeadlineExpired,

    /// <summary>The last permitted try failed or asked to retry.</summary>
    RetriesExhausted,
}
