namespace Akka.Durable;

/// <summary>Marks a command case with its protocol and reply type.</summary>
public interface IReplies<out TCommand, TReply> where TReply : notnull;
