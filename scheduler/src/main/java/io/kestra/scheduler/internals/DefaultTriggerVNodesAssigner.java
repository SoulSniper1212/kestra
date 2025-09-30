package io.kestra.scheduler.internals;

import io.kestra.core.utils.Disposable;
import io.kestra.scheduler.SchedulerEventQueue;
import io.kestra.scheduler.TriggerVNodesAssigner;
import io.kestra.scheduler.events.SchedulerEvent;
import io.kestra.scheduler.events.SchedulerEvent.VNodesAssignmentRelease;
import io.kestra.scheduler.events.SchedulerEvent.VNodesAssignmentRequest;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Default implementation of {@link TriggerVNodesAssigner} that assigns trigger virtual nodes (vNodes)
 * to active scheduler services.
 */
@Singleton
public class DefaultTriggerVNodesAssigner implements TriggerVNodesAssigner {
    
    private static final Logger LOG = LoggerFactory.getLogger(DefaultTriggerVNodesAssigner.class);
    
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    
    private final SchedulerEventQueue schedulerEventQueue;
    
    private volatile ControllerIdAndEpoch currentControllerIdAndEpoch;
    
    private volatile Disposable disposable;
    
    /**
     * Creates a new DefaultTriggerAssigner with the default vNode count of 16.
     */
    @Inject
    public DefaultTriggerVNodesAssigner(SchedulerEventQueue schedulerEventQueue) {
        this.schedulerEventQueue = schedulerEventQueue;
    }
    
    /**
     * Subscribes a {@link TriggerAssignmentListener} to receive notifications about trigger
     * vNode assignment changes for the given scheduler.
     *
     * @param schedulerId the unique identifier of the scheduler service
     * @param listener    the listener that will receive assignment notifications
     */
    @Override
    public void subscribe(String schedulerId, TriggerAssignmentListener listener) {
        Objects.requireNonNull(schedulerId, "schedulerId must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        
        if (stopped.get()) {
            throw new IllegalStateException("Trigger assigner has been stopped");
        }
        
        final LoggerTriggerAssignmentListener loggingListener = new LoggerTriggerAssignmentListener(listener, LOG);
        this.disposable = schedulerEventQueue.subscribe(event -> {
            
            if (!(event instanceof SchedulerEvent.VNodesAssignmentEvent vNodesAssignmentEvent)){
                return;
            }
            
            // Check whether the received event is stale
            if (currentControllerIdAndEpoch != null) {
                boolean sameController = vNodesAssignmentEvent.controllerId().equals(currentControllerIdAndEpoch.controllerId());
                boolean newerEpoch = vNodesAssignmentEvent.controllerEpoch().isAfter(currentControllerIdAndEpoch.controllerEpoch());
                /*
                 * Stale if one of these conditions is true :
                 * - Different controller, epoch ≤ current
                 * - Same controller, epoch < current
                 */
                boolean stale = (!sameController && !newerEpoch) || (sameController && vNodesAssignmentEvent.controllerEpoch().isBefore(currentControllerIdAndEpoch.controllerEpoch()));
                
                if (stale) {
                    LOG.warn("Received '{}' event from out-dated controller [id={}, epoch={}]. Ignored",
                        VNodesAssignmentRelease.class.getSimpleName(),
                        vNodesAssignmentEvent.controllerId(),
                        vNodesAssignmentEvent.controllerEpoch());
                    
                    schedulerEventQueue.send(new SchedulerEvent.VNodesAssignmentRejected(
                        Instant.now(),
                        vNodesAssignmentEvent.controllerId(),
                        vNodesAssignmentEvent.controllerEpoch()
                    ));
                }
            }
            
            if (event instanceof VNodesAssignmentRequest request) {
                loggingListener.onTriggerAssignmentRevoked();
                // Check whether this scheduler is part of the rebalance
                if (request.schedulers().contains(schedulerId)) {
                    currentControllerIdAndEpoch = new ControllerIdAndEpoch(request.controllerId(), request.controllerEpoch());
                    schedulerEventQueue.send(new SchedulerEvent.VNodesAssignmentReply(
                        Instant.now(),
                        request.controllerId(),
                        request.controllerEpoch(),
                        schedulerId
                    ));
                }
            }
            
            if (event instanceof VNodesAssignmentRelease release) {
                ControllerIdAndEpoch controllerIdAndEpoch = new ControllerIdAndEpoch(release.controllerId(), release.controllerEpoch());
                if (currentControllerIdAndEpoch == null) {
                    LOG.warn("Received '{}' event from unknown controller {}. Ignored",
                        VNodesAssignmentRelease.class.getSimpleName(), controllerIdAndEpoch);
                } else if (!currentControllerIdAndEpoch.equals(controllerIdAndEpoch)) {
                    LOG.warn("Received '{}' event from invalid controller. Expected {}, but was {}.",
                        VNodesAssignmentRelease.class.getSimpleName(), currentControllerIdAndEpoch, controllerIdAndEpoch);
                    
                    if (controllerIdAndEpoch.controllerEpoch().isAfter(currentControllerIdAndEpoch.controllerEpoch())) {
                        currentControllerIdAndEpoch = null;
                    }
                } else {
                    final Set<Integer> vnodes = release.assignments().get(schedulerId);
                    if (vnodes != null) {
                        loggingListener.onTriggerAssignmentAssigned(vnodes);
                    } else {
                        LOG.warn("Received '{}' from controller {} with no vnode assignment. This may indicate that this scheduler failed to revoke previously assigned vnodes before the rebalancing timeout.",
                            VNodesAssignmentRelease.class.getSimpleName(), currentControllerIdAndEpoch);
                    }
                    currentControllerIdAndEpoch = null;
                }
            }
        });
    }
    
    /**
     * Stops.
     * <p>
     * This method is idempotent and safe to call multiple times.
     */
    @PreDestroy
    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return; // Already stopped
        }
        
        if (disposable != null && !disposable.isDisposed()) {
            disposable.dispose();
        }
    }
    
    private record ControllerIdAndEpoch(String controllerId, Instant controllerEpoch){}
}
