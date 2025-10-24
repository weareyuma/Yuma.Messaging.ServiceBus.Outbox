#region Copyright & License

// Copyright © 2024-2025 Yuma
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// 
// http://www.apache.org/licenses/LICENSE-2.0
// 
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#endregion

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using Yuma.Messaging.Outbox;

namespace Yuma.Messaging.ServiceBus.Outbox;

public class ServiceBusBatchPublisher : IBatchMessagePublisher<ServiceBusMessage>
{
	public ServiceBusBatchPublisher(ILogger<ServiceBusBatchPublisher> logger)
	{
		ArgumentNullException.ThrowIfNull(logger);
		_logger = logger;
	}

	#region IBatchMessagePublisher<ServiceBusMessage> Members

	[SuppressMessage("Performance", "CA1848:Use the LoggerMessage delegates")] // TODO https://learn.microsoft.com/en-us/dotnet/core/extensions/high-performance-logging?WT.mc_id=DOP-MVP-4039670
	public async Task PublishAsync(string subject, IEnumerable<ServiceBusMessage> messages, CancellationToken cancellationToken = new())
	{
		// TODO keep logging ?
		if (_logger.IsEnabled(LogLevel.Trace))
			foreach (var message in messages)
				_logger.LogTrace(
					"ServiceBusBatchPublisher.PublishAsync(Subject:={Subject}, ServiceBusMessage.MessageId:={MessageId}, ServiceBusMessage.Body:={Body})",
					subject,
					message.MessageId,
					message.Body);

		await using var client = new ServiceBusClient(ResolveConnectionString(subject));
		await using var sender = client.CreateSender(ResolveQueueOrTopicName(subject));
		await sender.SendMessagesAsync(messages, cancellationToken);
	}

	#endregion

	private string ResolveQueueOrTopicName(string subject)
	{
		throw new NotImplementedException();
	}

	private string ResolveConnectionString(string subject)
	{
		throw new NotImplementedException();
	}

	private readonly ILogger<ServiceBusBatchPublisher> _logger;
}
