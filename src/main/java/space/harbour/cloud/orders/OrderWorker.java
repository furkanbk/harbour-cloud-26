package space.harbour.cloud.orders;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;

/**
 * Hosts the Order-Ahead workflow and activities.
 *
 * <p>Run against a local Temporal dev server (see {@code docs/order-workflow.md}):
 * <pre>{@code
 *   temporal server start-dev          # engine + Web UI on http://localhost:8233
 *   ./gradlew runOrderWorker           # or run this main() directly
 * }</pre>
 *
 * <p>Killing and restarting this process mid-order demonstrates F6: Temporal
 * replays the workflow from history and resumes exactly where it left off.
 */
public final class OrderWorker {

	public static final String TASK_QUEUE = "order-ahead";

	private OrderWorker() {
	}

	public static void main(String[] args) {
		WorkflowServiceStubs service = WorkflowServiceStubs.newLocalServiceStubs();
		WorkflowClient client = WorkflowClient.newInstance(service);
		WorkerFactory factory = WorkerFactory.newInstance(client);

		Worker worker = factory.newWorker(TASK_QUEUE);
		worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
		worker.registerActivitiesImplementations(new OrderActivitiesImpl());

		factory.start();
		System.out.println("Order-ahead worker started on task queue '" + TASK_QUEUE + "'");
	}
}
