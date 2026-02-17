Imports System.IO
Imports System.Threading
Imports Azure.Core
Imports Azure.Identity
Imports Confluent.Kafka
Imports Microsoft.Extensions.Configuration

Module Program

    Sub Main()
        Dim configuration = New ConfigurationBuilder() _
            .SetBasePath(Directory.GetCurrentDirectory()) _
            .AddJsonFile("appsettings.json", optional:=True, reloadOnChange:=True) _
            .AddEnvironmentVariables() _
            .Build()

        Dim kafka = configuration.GetSection("Kafka")

        Dim clientId = Environment.GetEnvironmentVariable("AZURE_CLIENT_ID")
        Dim tenantId = Environment.GetEnvironmentVariable("AZURE_TENANT_ID")
        Dim clientSecret = Environment.GetEnvironmentVariable("AZURE_CLIENT_SECRET")
        Dim scope = $"{clientId}/.default"

        Dim credential As TokenCredential
        If Not String.IsNullOrEmpty(tenantId) AndAlso Not String.IsNullOrEmpty(clientSecret) Then
            credential = New ClientSecretCredential(tenantId, clientId, clientSecret)
        Else
            credential = New DefaultAzureCredential()
        End If

        Dim insecureSsl As Boolean = False
        Boolean.TryParse(kafka("Ssl:EnableInsecureSsl"), insecureSsl)

        Dim config As New ConsumerConfig() With {
            .BootstrapServers = kafka("BootstrapServers"),
            .GroupId = kafka("GroupId"),
            .AutoOffsetReset = [Enum].Parse(Of AutoOffsetReset)(If(kafka("AutoOffsetReset"), "Earliest")),
            .EnableAutoCommit = Boolean.Parse(If(kafka("EnableAutoCommit"), "true")),
            .SecurityProtocol = [Enum].Parse(Of SecurityProtocol)(If(kafka("Security:SecurityProtocol"), "SaslSsl")),
            .SaslMechanism = [Enum].Parse(Of SaslMechanism)(If(kafka("Security:SaslMechanism"), "OAuthBearer")),
            .SslEndpointIdentificationAlgorithm = [Enum].Parse(Of SslEndpointIdentificationAlgorithm)(If(kafka("Ssl:SslEndpointIdentificationAlgorithm"), "None")),
            .SslCaLocation = If(Not String.IsNullOrEmpty(kafka("Ssl:SslCaLocation")), kafka("Ssl:SslCaLocation"), Nothing),
            .EnableSslCertificateVerification = Not insecureSsl
        }

        Dim topic = If(kafka("Topic"), "my-topic")

        Dim consumer = New ConsumerBuilder(Of String, String)(config) _
            .SetOAuthBearerTokenRefreshHandler(
                Sub(client, unused)
                    Try
                        Dim tokenRequestContext = New TokenRequestContext({scope})
                        Dim token = credential.GetToken(tokenRequestContext, Nothing)

                        client.OAuthBearerSetToken(
                            tokenValue:=token.Token,
                            lifetimeMs:=token.ExpiresOn.ToUnixTimeMilliseconds(),
                            principalName:=clientId)
                    Catch ex As Exception
                        client.OAuthBearerSetTokenFailure(ex.Message)
                    End Try
                End Sub) _
            .Build()

        Dim cts As New Threading.CancellationTokenSource()

        consumer.Subscribe(topic)
        Console.WriteLine($"Subscribed to topic: {topic}")
        Console.WriteLine("Waiting for messages... Press Ctrl+C to exit.")

        AddHandler Console.CancelKeyPress,
            Sub(sender, e)
                e.Cancel = True
                cts.Cancel()
            End Sub

        Try
            Do While Not cts.Token.IsCancellationRequested
                Try
                    Dim result = consumer.Consume(cts.Token)
                    If result IsNot Nothing AndAlso Not result.IsPartitionEOF Then
                        Console.WriteLine($"Received message at {result.TopicPartitionOffset}:")
                        Console.WriteLine($"  Key: {result.Message.Key}")
                        Console.WriteLine($"  Value: {result.Message.Value}")
                        Console.WriteLine($"  Timestamp: {result.Message.Timestamp.UtcDateTime}")
                    End If
                Catch ex As ConsumeException
                    Console.WriteLine($"Consume error: {ex.Error.Reason}")
                End Try
            Loop
        Catch ex As OperationCanceledException
            Console.WriteLine(vbLf & "Closing consumer...")
        End Try

        consumer.Close()
        Console.WriteLine("Consumer closed.")
    End Sub

End Module
