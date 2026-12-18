+++
title = "Cluster API MachineHealthCheck"
date = 2026-12-18
draft = false
tags = ["kubernetes", "cluster-api", "homelab"]
description = ""
ShowToc = true
+++

## Reconcile, top to bottom

{{< details summary="`machinehealthcheck_controller.go` L188–251: Reconcile" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L188-L251)

```go
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, reterr error) {
	reconcileStartTime := metav1.Now()
	log := ctrl.LoggerFrom(ctx)

	// Fetch the MachineHealthCheck instance
	mhc := &clusterv1.MachineHealthCheck{}
	if err := r.Client.Get(ctx, req.NamespacedName, mhc); err != nil {
		if apierrors.IsNotFound(err) {
			// Object not found, return.  Created objects are automatically garbage collected.
			// For additional cleanup logic use finalizers.
			return ctrl.Result{}, nil
		}

		// Error reading the object - requeue the request.
		return ctrl.Result{}, err
	}

	log = log.WithValues("Cluster", klog.KRef(mhc.Namespace, mhc.Spec.ClusterName))
	ctx = ctrl.LoggerInto(ctx, log)

	cluster, err := util.GetClusterByName(ctx, r.Client, mhc.Namespace, mhc.Spec.ClusterName)
	if err != nil {
		log.Error(err, "Failed to fetch Cluster for MachineHealthCheck")
		return ctrl.Result{}, err
	}

	// Initialize the patch helper
	patchHelper, err := patch.NewHelper(mhc, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}

	if isPaused, requeue, err := paused.EnsurePausedCondition(ctx, r.Client, cluster, mhc); err != nil || isPaused || requeue {
		return ctrl.Result{}, err
	}

	defer func() {
		// Always attempt to patch the object and status after each reconciliation.
		// Patch ObservedGeneration only if the reconciliation completed successfully
		patchOpts := []patch.Option{
			patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
				clusterv1.RemediationAllowedV1Beta1Condition,
			}},
			patch.WithOwnedConditions{Conditions: []string{
				clusterv1.PausedCondition,
				clusterv1.MachineHealthCheckRemediationAllowedCondition,
			}},
		}
		if reterr == nil {
			patchOpts = append(patchOpts, patch.WithStatusObservedGeneration{})
		}
		if err := patchHelper.Patch(ctx, mhc, patchOpts...); err != nil {
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()

	// Reconcile labels.
	if mhc.Labels == nil {
		mhc.Labels = make(map[string]string)
	}
	mhc.Labels[clusterv1.ClusterNameLabel] = mhc.Spec.ClusterName

	return r.reconcile(ctx, reconcileStartTime, log, cluster, mhc)
}
```

{{< /details >}}

The main `Reconcile` function is not very complicated. It just prepares the patch helper, sets the `cluster.x-k8s.io/cluster-name` label on the MHC, and calls `r.reconcile`, where all the magic happens.

{{< details summary="`machinehealthcheck_controller.go` L253–427: reconcile" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L253-L427)

```go
func (r *Reconciler) reconcile(ctx context.Context, reconcileStartTime metav1.Time, logger logr.Logger, cluster *clusterv1.Cluster, mhc *clusterv1.MachineHealthCheck) (ctrl.Result, error) {
	// Ensure the MachineHealthCheck is owned by the Cluster it belongs to
	mhc.SetOwnerReferences(util.EnsureOwnerRef(mhc.GetOwnerReferences(), metav1.OwnerReference{
		APIVersion: clusterv1.GroupVersion.String(),
		Kind:       "Cluster",
		Name:       cluster.Name,
		UID:        cluster.UID,
	}))

	// If the cluster is already initialized, get the remote cluster cache to use as a client.Reader.
	var remoteClient client.Client
	if conditions.IsTrue(cluster, clusterv1.ClusterControlPlaneInitializedCondition) {
		var err error
		remoteClient, err = r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
		if err != nil {
			return ctrl.Result{}, err
		}

		if err := r.watchClusterNodes(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
	}

	// fetch all targets
	logger.V(3).Info("Finding targets")
	targets, err := r.getTargetsFromMHC(ctx, logger, remoteClient, cluster, mhc)
	if err != nil {
		return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to fetch targets from MachineHealthCheck")
	}
	totalTargets := len(targets)
	mhc.Status.ExpectedMachines = new(int32(totalTargets))
	mhc.Status.Targets = make([]string, totalTargets)
	for i, t := range targets {
		mhc.Status.Targets[i] = t.Machine.Name
	}
	// do sort to avoid keep changing mhc.Status as the returned machines are not in order
	sort.Strings(mhc.Status.Targets)

	nodeStartupTimeout := mhc.Spec.Checks.NodeStartupTimeoutSeconds
	if nodeStartupTimeout == nil {
		nodeStartupTimeout = &clusterv1.DefaultNodeStartupTimeoutSeconds
	}

	// health check all targets and reconcile mhc status
	healthy, unhealthy, nextChecks, err := r.healthCheckTargets(targets, logger, reconcileStartTime, metav1.Duration{Duration: time.Duration(*nodeStartupTimeout) * time.Second})
	if err != nil {
		return ctrl.Result{}, err
	}
	mhc.Status.CurrentHealthy = new(int32(len(healthy)))

	// check MHC current health against UnhealthyLessThanOrEqualTo
	remediationAllowed, remediationCount, err := isAllowedRemediation(mhc)
	if err != nil {
		return ctrl.Result{}, pkgerrors.Wrapf(err, "error checking if remediation is allowed")
	}

	if !remediationAllowed {
		var message string

		if mhc.Spec.Remediation.TriggerIf.UnhealthyInRange == "" {
			maxUnhealthyValue := new(ptr.Deref(mhc.Spec.Remediation.TriggerIf.UnhealthyLessThanOrEqualTo, defaultMaxUnhealthy)).String()
			logger.V(3).Info(
				"Short-circuiting remediation",
				totalTargetKeyLog, totalTargets,
				maxUnhealthyKeyLog, maxUnhealthyValue,
				unhealthyTargetsKeyLog, len(unhealthy),
			)
			message = fmt.Sprintf("Remediation is not allowed, the number of not started or unhealthy machines exceeds maxUnhealthy (total: %v, unhealthy: %v, maxUnhealthy: %v)",
				totalTargets,
				len(unhealthy),
				maxUnhealthyValue)
		} else {
			logger.V(3).Info(
				"Short-circuiting remediation",
				totalTargetKeyLog, totalTargets,
				unhealthyRangeKeyLog, mhc.Spec.Remediation.TriggerIf.UnhealthyInRange,
				unhealthyTargetsKeyLog, len(unhealthy),
			)
			message = fmt.Sprintf("Remediation is not allowed, the number of not started or unhealthy machines does not fall within the range (total: %v, unhealthy: %v, unhealthyRange: %v)",
				totalTargets,
				len(unhealthy),
				mhc.Spec.Remediation.TriggerIf.UnhealthyInRange)
		}

		// Remediation not allowed, the number of not started or unhealthy machines either exceeds maxUnhealthy (or) not within unhealthyRange
		mhc.Status.RemediationsAllowed = ptr.To[int32](0)
		v1beta1conditions.Set(mhc, &clusterv1.Condition{
			Type:     clusterv1.RemediationAllowedV1Beta1Condition,
			Status:   corev1.ConditionFalse,
			Severity: clusterv1.ConditionSeverityWarning,
			Reason:   clusterv1.TooManyUnhealthyV1Beta1Reason,
			Message:  message,
		})

		conditions.Set(mhc, metav1.Condition{
			Type:    clusterv1.MachineHealthCheckRemediationAllowedCondition,
			Status:  metav1.ConditionFalse,
			Reason:  clusterv1.MachineHealthCheckTooManyUnhealthyReason,
			Message: message,
		})

		// If there are no unhealthy target, skip publishing the `RemediationRestricted` event to avoid misleading.
		if len(unhealthy) != 0 {
			r.recorder.Event(
				mhc,
				corev1.EventTypeWarning,
				EventRemediationRestricted,
				message,
			)
		}
		errList := []error{}
		for _, t := range append(healthy, unhealthy...) {
			patchOpts := []patch.Option{
				patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
					clusterv1.MachineHealthCheckSucceededV1Beta1Condition,
					// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
				}},
				patch.WithOwnedConditions{Conditions: []string{
					clusterv1.MachineHealthCheckSucceededCondition,
					// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
					// (Same for ExternallyRemediated condition)
				}},
			}
			if err := t.patchHelper.Patch(ctx, t.Machine, patchOpts...); err != nil {
				errList = append(errList, pkgerrors.Wrapf(err, "failed to patch machine status for machine: %s/%s", t.Machine.Namespace, t.Machine.Name))
				continue
			}
		}
		if len(errList) > 0 {
			return ctrl.Result{}, kerrors.NewAggregate(errList)
		}
		// TODO: consider also requeuing based on nextCheck here (i.e. even if remediations are not allowed)
		return reconcile.Result{}, nil
	}

	if mhc.Spec.Remediation.TriggerIf.UnhealthyInRange == "" {
		logger.V(3).Info(
			"Remediations are allowed",
			totalTargetKeyLog, totalTargets,
			maxUnhealthyKeyLog, new(ptr.Deref(mhc.Spec.Remediation.TriggerIf.UnhealthyLessThanOrEqualTo, defaultMaxUnhealthy)).String(),
			unhealthyTargetsKeyLog, len(unhealthy),
		)
	} else {
		logger.V(3).Info(
			"Remediations are allowed",
			totalTargetKeyLog, totalTargets,
			unhealthyRangeKeyLog, mhc.Spec.Remediation.TriggerIf.UnhealthyInRange,
			unhealthyTargetsKeyLog, len(unhealthy),
		)
	}

	// Remediation is allowed so unhealthyMachineCount is within unhealthyRange (or) maxUnhealthy - unhealthyMachineCount >= 0
	mhc.Status.RemediationsAllowed = new(remediationCount)
	v1beta1conditions.MarkTrue(mhc, clusterv1.RemediationAllowedV1Beta1Condition)

	conditions.Set(mhc, metav1.Condition{
		Type:   clusterv1.MachineHealthCheckRemediationAllowedCondition,
		Status: metav1.ConditionTrue,
		Reason: clusterv1.MachineHealthCheckRemediationAllowedReason,
	})

	errList := r.patchUnhealthyTargets(ctx, logger, unhealthy, cluster, mhc)
	errList = append(errList, r.patchHealthyTargets(ctx, logger, healthy, mhc)...)

	// handle update errors
	if len(errList) > 0 {
		return reconcile.Result{}, kerrors.NewAggregate(errList)
	}

	if nextCheck := minDuration(nextChecks); nextCheck > 0 {
		return ctrl.Result{RequeueAfter: nextCheck}, nil
	}

	return ctrl.Result{}, nil
}
```

{{< /details >}}

First, it sets the MHC's OwnerReference to the Cluster. Next, it filters the target Machines with the MHC's label selector. Then it sorts out which Machines are healthy and which are not.

### Picking the targets

{{< details summary="`machinehealthcheck_targets.go` L324–367: getTargetsFromMHC" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L324-L367)

```go
func (r *Reconciler) getTargetsFromMHC(ctx context.Context, logger logr.Logger, clusterClient client.Reader, cluster *clusterv1.Cluster, mhc *clusterv1.MachineHealthCheck) ([]healthCheckTarget, error) {
	machines, err := r.getMachinesFromMHC(ctx, mhc)
	if err != nil {
		return nil, pkgerrors.Wrap(err, "error getting machines from MachineHealthCheck")
	}
	if len(machines) == 0 {
		return nil, nil
	}

	targets := []healthCheckTarget{}
	for k := range machines {
		logger := logger.WithValues("Machine", klog.KObj(&machines[k]))
		skip, reason := shouldSkipRemediation(&machines[k])
		if skip {
			logger.Info("Skipping remediation", "reason", reason)
			continue
		}

		patchHelper, err := patch.NewHelper(&machines[k], r.Client)
		if err != nil {
			return nil, err
		}
		target := healthCheckTarget{
			Cluster:     cluster,
			MHC:         mhc,
			Machine:     &machines[k],
			patchHelper: patchHelper,
		}
		if clusterClient != nil {
			node, err := r.getNodeFromMachine(ctx, clusterClient, target.Machine)
			if err != nil {
				if !apierrors.IsNotFound(err) {
					return nil, pkgerrors.Wrap(err, "error getting node")
				}

				// A node has been seen for this machine, but it no longer exists
				target.nodeMissing = true
			}
			target.Node = node
		}
		targets = append(targets, target)
	}
	return targets, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L371–389: getMachinesFromMHC" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L371-L389)

```go
func (r *Reconciler) getMachinesFromMHC(ctx context.Context, mhc *clusterv1.MachineHealthCheck) ([]clusterv1.Machine, error) {
	selector, err := metav1.LabelSelectorAsSelector(metav1.CloneSelectorAndAddLabel(
		&mhc.Spec.Selector, clusterv1.ClusterNameLabel, mhc.Spec.ClusterName,
	))
	if err != nil {
		return nil, pkgerrors.Wrap(err, "failed to build selector")
	}

	var machineList clusterv1.MachineList
	if err := r.Client.List(
		ctx,
		&machineList,
		client.MatchingLabelsSelector{Selector: selector},
		client.InNamespace(mhc.GetNamespace()),
	); err != nil {
		return nil, pkgerrors.Wrap(err, "failed to list machines")
	}
	return machineList.Items, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L393–408: getNodeFromMachine" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L393-L408)

```go
func (r *Reconciler) getNodeFromMachine(ctx context.Context, clusterClient client.Reader, machine *clusterv1.Machine) (*corev1.Node, error) {
	if !machine.Status.NodeRef.IsDefined() {
		return nil, nil
	}

	node := &corev1.Node{}
	nodeKey := types.NamespacedName{
		Name: machine.Status.NodeRef.Name,
	}

	// if it cannot find a node, send a nil node back...
	if err := clusterClient.Get(ctx, nodeKey, node); err != nil {
		return nil, err
	}
	return node, nil
}
```

{{< /details >}}

`getTargetsFromMHC` first calls `getMachinesFromMHC`, which simply filters Machines with the label selector. For each selected Machine, it calls `shouldSkipRemediation` to check whether the Machine should be skipped. If so, it logs it and moves on to the next one. If not, it creates a `healthCheckTarget` struct and gets the Node from the workload cluster. `getTargetsFromMHC` returns a list of these structs, each holding the Machine, the Cluster, the Node, a patch helper and the MHC itself.

### Deciding a Machine is unhealthy

{{< details summary="`machinehealthcheck_targets.go` L412–450: healthCheckTargets" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L412-L450)

```go
func (r *Reconciler) healthCheckTargets(targets []healthCheckTarget, logger logr.Logger, reconcileStartTime metav1.Time, timeoutForMachineToHaveNode metav1.Duration) ([]healthCheckTarget, []healthCheckTarget, []time.Duration, error) {
	var nextChecks []time.Duration
	var unhealthy []healthCheckTarget
	var healthy []healthCheckTarget

	for _, t := range targets {
		logger := logger.WithValues("Machine", klog.KObj(t.Machine), "Node", klog.KObj(t.Node))
		logger.V(3).Info("Health checking target")
		needsRemediation, nextCheck, err := t.needsRemediation(r.ProgramCache, r.expressionResultCache, logger, reconcileStartTime, timeoutForMachineToHaveNode)
		if err != nil {
			return nil, nil, nil, err
		}

		if nextCheck > 0 && !needsRemediation {
			r.logRateLimiter.InfoAtMostEvery(logger, logRateLimitInterval, waitingForMachineGoUnhealthyKey(t.MHC, t.Machine), "Target is likely to go unhealthy", "timeUntilUnhealthy", nextCheck.Truncate(time.Second/10).String())
		} else {
			r.logRateLimiter.Forget(waitingForMachineGoUnhealthyKey(t.MHC, t.Machine))
		}

		if nextCheck > 0 {
			nextChecks = append(nextChecks, nextCheck)
		}

		if needsRemediation {
			unhealthy = append(unhealthy, t)
		} else if t.Machine.DeletionTimestamp.IsZero() && t.Node != nil {
			healthy = append(healthy, t)
			// TODO: Let's move setting the HealthCheckSucceeded condition into needsRemediation
			v1beta1conditions.MarkTrue(t.Machine, clusterv1.MachineHealthCheckSucceededV1Beta1Condition)

			conditions.Set(t.Machine, metav1.Condition{
				Type:   clusterv1.MachineHealthCheckSucceededCondition,
				Status: metav1.ConditionTrue,
				Reason: clusterv1.MachineHealthCheckSucceededReason,
			})
		}
	}
	return healthy, unhealthy, nextChecks, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L83–185: needsRemediation" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L83-L185)

```go
func (t *healthCheckTarget) needsRemediation(programCache cache.Cache[cel.ProgramEntry], expressionResultCache cache.Cache[cel.ExpressionResultEntry], logger logr.Logger, reconcileStartTime metav1.Time, timeoutForMachineToHaveNode metav1.Duration) (bool, time.Duration, error) {
	if annotations.HasRemediateMachine(t.Machine) {
		v1beta1conditions.MarkFalse(t.Machine, clusterv1.MachineHealthCheckSucceededV1Beta1Condition, clusterv1.HasRemediateMachineAnnotationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "Marked for remediation via remediate-machine annotation")
		logger.V(3).Info("Target is marked for remediation via remediate-machine annotation")

		conditions.Set(t.Machine, metav1.Condition{
			Type:    clusterv1.MachineHealthCheckSucceededCondition,
			Status:  metav1.ConditionFalse,
			Reason:  clusterv1.MachineHealthCheckHasRemediateAnnotationReason,
			Message: "Health check failed: marked for remediation via cluster.x-k8s.io/remediate-machine annotation",
		})
		return true, time.Duration(0), nil
	}

	// Don't penalize any Machine/Node if the control plane has not been initialized
	// Exception of this rule are control plane machine itself, so the first control plane machine can be remediated.
	if !conditions.IsTrue(t.Cluster, clusterv1.ClusterControlPlaneInitializedCondition) && !util.IsControlPlaneMachine(t.Machine) {
		logger.V(5).Info("Not evaluating target health because the control plane has not yet been initialized")
		// Return a nextCheck time of 0 because we'll get requeued when the Cluster is updated.
		return false, 0, nil
	}

	// Don't penalize any Machine/Node if the cluster infrastructure is not ready.
	if !conditions.IsTrue(t.Cluster, clusterv1.ClusterInfrastructureReadyCondition) {
		logger.V(5).Info("Not evaluating target health because the cluster infrastructure is not ready")
		// Return a nextCheck time of 0 because we'll get requeued when the Cluster is updated.
		return false, 0, nil
	}

	// Check machine conditions
	unhealthyMachineMessages, nextMachineCheck := t.machineChecks(logger, reconcileStartTime)

	// Check node conditions
	nodeConditionReason, nodeV1beta1ConditionReason, unhealthyNodeMessages, nextNodeCheck := t.nodeChecks(logger, reconcileStartTime, timeoutForMachineToHaveNode)

	// Evaluate expressions, even if the node has not been set yet (t.Node == nil), so that expressions
	// which don't depend on the node (e.g. ones only checking machine conditions) can still take effect.
	unhealthyExpressionsMessages, nextExpressionCheck, err := cel.EvaluateExpressions(programCache, expressionResultCache, t.MHC, t.Node, t.Machine, reconcileStartTime)
	if err != nil {
		return false, 0, err
	}

	var nextChecks []time.Duration
	if nextMachineCheck > 0 {
		nextChecks = append(nextChecks, nextMachineCheck)
	}
	if nextNodeCheck > 0 {
		nextChecks = append(nextChecks, nextNodeCheck)
	}
	if nextExpressionCheck > 0 {
		nextChecks = append(nextChecks, nextExpressionCheck)
	}
	nextCheck := minDuration(nextChecks)

	// Combine results
	if len(unhealthyMachineMessages) == 0 && len(unhealthyNodeMessages) == 0 && len(unhealthyExpressionsMessages) == 0 {
		// Note: We want to check again at a certain time for cases where we know
		// that it's likely that the result of the computation will change.
		// E.g., if a condition just has to stay the same for a while and then the result would change.
		return false, nextCheck, nil
	}

	reason := nodeConditionReason
	v1beta1Reason := nodeV1beta1ConditionReason
	if len(unhealthyMachineMessages) > 0 || len(unhealthyExpressionsMessages) > 0 {
		reason = clusterv1.MachineHealthCheckUnhealthyMachineReason
		v1beta1Reason = clusterv1.UnhealthyMachineConditionV1Beta1Reason
	}

	// Combine all messages into a single comprehensive message
	allMessages := append(append(unhealthyMachineMessages, unhealthyNodeMessages...), unhealthyExpressionsMessages...)

	var conditionMessage strings.Builder
	conditionMessage.WriteString("Health check failed:\n")
	for i, m := range allMessages {
		fmt.Fprintf(&conditionMessage, "  * %s", m)
		if i != len(allMessages)-1 {
			conditionMessage.WriteString("\n")
		}
	}

	conditions.Set(t.Machine, metav1.Condition{
		Type:    clusterv1.MachineHealthCheckSucceededCondition,
		Status:  metav1.ConditionFalse,
		Reason:  reason,
		Message: conditionMessage.String(),
	})

	// v1beta1 condition message formatting:
	// - For NodeNotFound (node deleted), the legacy condition historically has an empty message.
	// - For all other reasons (e.g., NodeStartupTimeout, UnhealthyNodeCondition, UnhealthyMachineCondition),
	//   include a concise, semicolon-separated list of messages without the "Health check failed" prefix.
	v1beta1Message := ""
	if v1beta1Reason != clusterv1.NodeNotFoundV1Beta1Reason {
		v1beta1Message = strings.Join(allMessages, "; ")
	}
	v1beta1conditions.MarkFalse(t.Machine, clusterv1.MachineHealthCheckSucceededV1Beta1Condition, v1beta1Reason, clusterv1.ConditionSeverityWarning, "%s", v1beta1Message)

	// Note: Also if the Machine needs remediation we want to check again at a certain time for cases where we know
	// that it's likely that the result of the computation will change.
	// E.g., if a condition just has to stay the same for a while and then the result would change.
	return true, nextCheck, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L226–320: nodeChecks" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L226-L320)

```go
func (t *healthCheckTarget) nodeChecks(logger logr.Logger, reconcileStartTime metav1.Time, timeoutForMachineToHaveNode metav1.Duration) (string, string, []string, time.Duration) {
	var nextChecks []time.Duration

	// Machine has Status.NodeRef set, although we couldn't find the node in the workload cluster.
	if t.nodeMissing {
		logger.V(3).Info("Target is unhealthy: node is missing")
		nodeMissingMessage := fmt.Sprintf("Node %s has been deleted", t.Machine.Status.NodeRef.Name)
		return clusterv1.MachineHealthCheckNodeDeletedReason, clusterv1.NodeNotFoundV1Beta1Reason, []string{nodeMissingMessage}, time.Duration(0)
	}

	// the node has not been set yet
	if t.Node == nil {
		if timeoutForMachineToHaveNode == disabledNodeStartupTimeout {
			// Startup timeout is disabled so no need to go any further.
			// No node yet to check conditions, can return early here.
			return "", "", nil, time.Duration(0)
		}

		controlPlaneInitialized := conditions.GetLastTransitionTime(t.Cluster, clusterv1.ClusterControlPlaneInitializedCondition)
		clusterInfraReady := conditions.GetLastTransitionTime(t.Cluster, clusterv1.ClusterInfrastructureReadyCondition)
		machineInfraReady := conditions.GetLastTransitionTime(t.Machine, clusterv1.MachineInfrastructureReadyCondition)
		machineCreationTime := t.Machine.CreationTimestamp.Time

		// Use the latest of the following timestamps.
		comparisonTime := machineCreationTime
		loggerComparison := logger
		if clusterInfraReady != nil {
			loggerComparison = loggerComparison.WithValues("clusterInfraReadyTime", clusterInfraReady)
		}
		if controlPlaneInitialized != nil {
			loggerComparison = loggerComparison.WithValues("controlPlaneInitializedTime", controlPlaneInitialized)
		}
		if machineInfraReady != nil {
			loggerComparison = loggerComparison.WithValues("machineInfraReadyTime", machineInfraReady)
		}
		loggerComparison.V(5).Info("Determining comparison time", "machineCreationTime", machineCreationTime)

		if conditions.IsTrue(t.Cluster, clusterv1.ClusterControlPlaneInitializedCondition) && controlPlaneInitialized != nil && controlPlaneInitialized.After(comparisonTime) {
			comparisonTime = controlPlaneInitialized.Time
		}
		if conditions.IsTrue(t.Cluster, clusterv1.ClusterInfrastructureReadyCondition) && clusterInfraReady != nil && clusterInfraReady.After(comparisonTime) {
			comparisonTime = clusterInfraReady.Time
		}
		if conditions.IsTrue(t.Machine, clusterv1.MachineInfrastructureReadyCondition) && machineInfraReady != nil && machineInfraReady.After(comparisonTime) {
			comparisonTime = machineInfraReady.Time
		}
		logger.V(5).Info("Using comparison time", "time", comparisonTime)

		timeoutDuration := timeoutForMachineToHaveNode.Duration
		if comparisonTime.Add(timeoutForMachineToHaveNode.Duration).Before(reconcileStartTime.Time) {
			logger.V(3).Info("Target is unhealthy: machine has no node", "duration", timeoutDuration)
			nodeTimeoutMessage := fmt.Sprintf("Node failed to report startup in %s", timeoutDuration)
			return clusterv1.MachineHealthCheckNodeStartupTimeoutReason, clusterv1.NodeStartupTimeoutV1Beta1Reason, []string{nodeTimeoutMessage}, time.Duration(0)
		}

		durationUnhealthy := reconcileStartTime.Sub(comparisonTime)
		nextCheck := timeoutDuration - durationUnhealthy + time.Second
		return "", "", nil, nextCheck
	}

	// check node conditions (only when node is available)
	var unhealthyNodeMessages []string
	for _, c := range t.MHC.Spec.Checks.UnhealthyNodeConditions {
		nodeCondition := getNodeCondition(t.Node, c.Type)

		// Skip when current node condition is different from the one reported
		// in the MachineHealthCheck.
		if nodeCondition == nil || nodeCondition.Status != c.Status {
			continue
		}

		// If the node condition has been in the unhealthy state for longer than the
		// timeout, mark as unhealthy and collect the message.
		timeoutSecondsDuration := time.Duration(ptr.Deref(c.TimeoutSeconds, 0)) * time.Second

		if nodeCondition.LastTransitionTime.Add(timeoutSecondsDuration).Before(reconcileStartTime.Time) {
			unhealthyNodeMessages = append(unhealthyNodeMessages, fmt.Sprintf("Condition %s on Node is reporting status %s with reason %s for more than %s",
				c.Type, c.Status, nodeCondition.Reason, timeoutSecondsDuration.String()))
			logger.V(3).Info(fmt.Sprintf("Target is unhealthy: Node condition is in unhealthy state more than %s", timeoutSecondsDuration.String()),
				"condition", c.Type, "state", c.Status, "reason", nodeCondition.Reason, "message", nodeCondition.Message)
			continue
		}

		durationUnhealthy := reconcileStartTime.Sub(nodeCondition.LastTransitionTime.Time)
		nextCheck := timeoutSecondsDuration - durationUnhealthy + time.Second
		if nextCheck > 0 {
			nextChecks = append(nextChecks, nextCheck)
		}
	}

	if len(unhealthyNodeMessages) > 0 {
		return clusterv1.MachineHealthCheckUnhealthyNodeReason, clusterv1.UnhealthyNodeConditionV1Beta1Reason, unhealthyNodeMessages, time.Duration(0)
	}
	return "", "", nil, minDuration(nextChecks)
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L187–224: machineChecks" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L187-L224)

```go
func (t *healthCheckTarget) machineChecks(logger logr.Logger, reconcileStartTime metav1.Time) ([]string, time.Duration) {
	var unhealthyMachineMessages []string
	var nextChecks []time.Duration

	// Always check machine conditions first, regardless of node state
	for _, c := range t.MHC.Spec.Checks.UnhealthyMachineConditions {
		machineCondition := getMachineCondition(t.Machine, c.Type)

		// Skip when current machine condition is different from the one reported
		// in the MachineHealthCheck.
		if machineCondition == nil || machineCondition.Status != c.Status {
			continue
		}

		// If the machine condition has been in the unhealthy state for longer than the
		// timeout, mark as unhealthy and collect the message.
		timeoutSecondsDuration := time.Duration(ptr.Deref(c.TimeoutSeconds, 0)) * time.Second

		if machineCondition.LastTransitionTime.Add(timeoutSecondsDuration).Before(reconcileStartTime.Time) {
			unhealthyMachineMessages = append(unhealthyMachineMessages, fmt.Sprintf("Condition %s on Machine is reporting status %s with reason %s for more than %s",
				c.Type, c.Status, machineCondition.Reason, timeoutSecondsDuration.String()))
			logger.V(3).Info(fmt.Sprintf("Target is unhealthy: Machine condition is in unhealthy state more than %s", timeoutSecondsDuration.String()),
				"condition", c.Type, "state", c.Status, "reason", machineCondition.Reason, "message", machineCondition.Message)
			continue
		}

		durationUnhealthy := reconcileStartTime.Sub(machineCondition.LastTransitionTime.Time)
		nextCheck := timeoutSecondsDuration - durationUnhealthy + time.Second
		if nextCheck > 0 {
			nextChecks = append(nextChecks, nextCheck)
		}
	}

	if len(unhealthyMachineMessages) > 0 {
		return unhealthyMachineMessages, time.Duration(0)
	}
	return nil, minDuration(nextChecks)
}
```

{{< /details >}}

`healthCheckTargets` splits the targets into healthy and unhealthy with `needsRemediation`, which goes through these steps in order:

1. The Machine has the `cluster.x-k8s.io/remediate-machine` annotation: unhealthy right away. This is how you ask for a remediation by hand.
2. If the control plane isn't initialized or the Cluster infrastructure isn't ready, we skip.
3. `machineChecks`: for each entry in `spec.checks.unhealthyMachineConditions`, the Machine is unhealthy if it has had that condition with that status for longer than the timeout. If the timeout hasn't run out yet, mark it when it will with `nextCheck`
4. `nodeChecks`:
   - `nodeRef` is set but the Node is gone: unhealthy (`NodeDeleted`).
   - No Node yet: unhealthy once `spec.checks.nodeStartupTimeoutSeconds` (10 minutes by default) runs out (`NodeStartupTimeout`). The clock starts when the Cluster and the Machine's infrastructure are ready, not when the Machine is created.
   - The Node exists: the same loop as `machineChecks`, over `spec.checks.unhealthyNodeConditions`.
5. The CEL expressions in `spec.checks.unhealthyExpressions` (new in v1.15). They run even without a Node.
6. If anything failed, `HealthCheckSucceeded` is set to False. If not, the earliest timeout from steps 3–5 tells MHC when to check again.

### When not to remediate

{{< details summary="`machinehealthcheck_controller.go` L744–768: isAllowedRemediation" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L744-L768)

```go
func isAllowedRemediation(mhc *clusterv1.MachineHealthCheck) (bool, int32, error) {
	var remediationAllowed bool
	var remediationCount int32
	if mhc.Spec.Remediation.TriggerIf.UnhealthyInRange != "" {
		minVal, maxVal, err := getUnhealthyRange(mhc)
		if err != nil {
			return false, 0, err
		}
		unhealthyMachineCount := unhealthyMachineCount(mhc)
		remediationAllowed = unhealthyMachineCount >= minVal && unhealthyMachineCount <= maxVal
		remediationCount = int32(maxVal - unhealthyMachineCount)
		return remediationAllowed, remediationCount, nil
	}

	maxUnhealthy, err := getMaxUnhealthy(mhc)
	if err != nil {
		return false, 0, err
	}

	// Remediation is not allowed if unhealthy is above maxUnhealthy
	unhealthyMachineCount := unhealthyMachineCount(mhc)
	remediationAllowed = unhealthyMachineCount <= maxUnhealthy
	remediationCount = int32(maxUnhealthy - unhealthyMachineCount)
	return remediationAllowed, remediationCount, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_controller.go` L772–793: getUnhealthyRange" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L772-L793)

```go
func getUnhealthyRange(mhc *clusterv1.MachineHealthCheck) (int, int, error) {
	// remove '[' and ']'
	unhealthyRange := (mhc.Spec.Remediation.TriggerIf.UnhealthyInRange)[1 : len(mhc.Spec.Remediation.TriggerIf.UnhealthyInRange)-1]

	parts := strings.Split(unhealthyRange, "-")

	minVal, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return 0, 0, err
	}

	maxVal, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return 0, 0, err
	}

	if maxVal < minVal {
		return 0, 0, pkgerrors.Errorf("max value %d cannot be less than min value %d for unhealthyRange", maxVal, minVal)
	}

	return int(minVal), int(maxVal), nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_controller.go` L795–801: getMaxUnhealthy" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L795-L801)

```go
func getMaxUnhealthy(mhc *clusterv1.MachineHealthCheck) (int, error) {
	maxUnhealthy, err := intstr.GetScaledValueFromIntOrPercent(new(ptr.Deref(mhc.Spec.Remediation.TriggerIf.UnhealthyLessThanOrEqualTo, defaultMaxUnhealthy)), int(ptr.Deref[int32](mhc.Status.ExpectedMachines, 0)), false)
	if err != nil {
		return 0, err
	}
	return maxUnhealthy, nil
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_targets.go` L493–503: shouldSkipRemediation" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_targets.go#L493-L503)

```go
func shouldSkipRemediation(m *clusterv1.Machine) (bool, string) {
	if annotations.HasPaused(m) {
		return true, fmt.Sprintf("machine has %q annotation", clusterv1.PausedAnnotation)
	}

	if annotations.HasSkipRemediation(m) {
		return true, fmt.Sprintf("machine has %q annotation", clusterv1.MachineSkipRemediationAnnotation)
	}

	return false, ""
}
```

{{< /details >}}

An unhealthy Machine isn't always remediated. Two things can hold it back.

**One Machine: `shouldSkipRemediation`.** A Machine with the `cluster.x-k8s.io/paused` or `cluster.x-k8s.io/skip-remediation` annotation is dropped in `getTargetsFromMHC`. It isn't checked, patched or counted at all, so this is the annotation to use when you want to keep a broken Machine around to debug it.

**The whole MHC: `isAllowedRemediation`.** If many Machines look unhealthy at once, a network or control plane problem is more likely than many broken Machines, and replacing them would only make it worse. It counts `expectedMachines - currentHealthy`, so Machines still waiting for their Node count too, and compares that with `spec.remediation.triggerIf`:

- `unhealthyLessThanOrEqualTo`: a number or a percentage, rounded down. The default is `100%`, so the breaker is off unless you set it.
- `unhealthyInRange`, e.g. `"[2-5]"`: wins if both are set. Note the lower end: with `[2-5]`, a single unhealthy Machine is not remediated.

It's all or nothing. When remediation is allowed, every unhealthy target is marked. When it isn't, MHC sets its `RemediationAllowed` condition to False (`TooManyUnhealthy`) and patches only `HealthCheckSucceeded`, not `OwnerRemediated`, so the Machine shows as unhealthy but nothing replaces it. MHC doesn't requeue either. It looks again only when a Machine or a Node changes.

### Marking the Machine

{{< details summary="`machinehealthcheck_controller.go` L430–470: patchHealthyTargets" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L430-L470)

```go
func (r *Reconciler) patchHealthyTargets(ctx context.Context, logger logr.Logger, healthy []healthCheckTarget, m *clusterv1.MachineHealthCheck) []error {
	errList := []error{}
	for _, t := range healthy {
		if m.Spec.Remediation.TemplateRef.IsDefined() {
			// Get remediation request object
			obj, err := r.getExternalRemediationRequest(ctx, m, t.Machine.Name)
			if err != nil {
				if !apierrors.IsNotFound(pkgerrors.Cause(err)) {
					wrappedErr := pkgerrors.Wrapf(err, "failed to fetch remediation request for machine %q in namespace %q within cluster %q", t.Machine.Name, t.Machine.Namespace, t.Machine.Spec.ClusterName)
					errList = append(errList, wrappedErr)
				}
				continue
			}
			// Check that obj has no DeletionTimestamp to avoid hot loop
			if obj.GetDeletionTimestamp() == nil {
				// Issue a delete for remediation request.
				if err := r.Client.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
					errList = append(errList, pkgerrors.Wrapf(err, "failed to delete %v %q for Machine %q", obj.GroupVersionKind(), obj.GetName(), t.Machine.Name))
					continue
				}
			}
		}

		patchOpts := []patch.Option{
			patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
				clusterv1.MachineHealthCheckSucceededV1Beta1Condition,
				// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
			}},
			patch.WithOwnedConditions{Conditions: []string{
				clusterv1.MachineHealthCheckSucceededCondition,
				// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
				// (Same for ExternallyRemediated condition)
			}},
		}
		if err := t.patchHelper.Patch(ctx, t.Machine, patchOpts...); err != nil {
			logger.Error(err, "failed to patch healthy machine status for machine", "Machine", klog.KObj(t.Machine))
			errList = append(errList, pkgerrors.Wrapf(err, "failed to patch healthy machine status for machine: %s/%s", t.Machine.Namespace, t.Machine.Name))
		}
	}
	return errList
}
```

{{< /details >}}

{{< details summary="`machinehealthcheck_controller.go` L473–596: patchUnhealthyTargets" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L473-L596)

```go
func (r *Reconciler) patchUnhealthyTargets(ctx context.Context, logger logr.Logger, unhealthy []healthCheckTarget, cluster *clusterv1.Cluster, m *clusterv1.MachineHealthCheck) []error {
	// mark for remediation
	errList := []error{}
	for _, t := range unhealthy {
		logger := logger.WithValues("Machine", klog.KObj(t.Machine), "Node", klog.KObj(t.Node))
		condition := conditions.Get(t.Machine, clusterv1.MachineHealthCheckSucceededCondition)

		if annotations.IsPaused(cluster, t.Machine) {
			logger.Info("Machine has failed health check, but machine is paused so skipping remediation", "reason", condition.Reason, "message", condition.Message)
		} else {
			if m.Spec.Remediation.TemplateRef.IsDefined() {
				// If external remediation request already exists,
				// return early
				if r.externalRemediationRequestExists(ctx, m, t.Machine.Name) {
					return errList
				}

				cloneOwnerRef := &metav1.OwnerReference{
					APIVersion: clusterv1.GroupVersion.String(),
					Kind:       "Machine",
					Name:       t.Machine.Name,
					UID:        t.Machine.UID,
				}

				from, err := external.Get(ctx, r.Client, m.Spec.Remediation.TemplateRef.ToObjectReference(m.Namespace))
				if err != nil {
					v1beta1conditions.MarkFalse(m, clusterv1.ExternalRemediationTemplateAvailableV1Beta1Condition, clusterv1.ExternalRemediationTemplateNotFoundV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

					conditions.Set(t.Machine, metav1.Condition{
						Type:    clusterv1.MachineExternallyRemediatedCondition,
						Status:  metav1.ConditionFalse,
						Reason:  clusterv1.MachineExternallyRemediatedRemediationTemplateNotFoundReason,
						Message: fmt.Sprintf("Error retrieving remediation template %s %s", m.Spec.Remediation.TemplateRef.Kind, klog.KRef(m.Namespace, m.Spec.Remediation.TemplateRef.Name)),
					})
					errList = append(errList, pkgerrors.Wrapf(err, "error retrieving remediation template %v %q for machine %q in namespace %q within cluster %q", m.Spec.Remediation.TemplateRef.GroupVersionKind(), m.Spec.Remediation.TemplateRef.Name, t.Machine.Name, t.Machine.Namespace, m.Spec.ClusterName))
					return errList
				}

				generateTemplateInput := &external.GenerateTemplateInput{
					Template:    from,
					TemplateRef: m.Spec.Remediation.TemplateRef.ToObjectReference(m.Namespace),
					Namespace:   t.Machine.Namespace,
					ClusterName: t.Machine.Spec.ClusterName,
					OwnerRef:    cloneOwnerRef,
				}
				to, err := external.GenerateTemplate(generateTemplateInput)
				if err != nil {
					errList = append(errList, pkgerrors.Wrapf(err, "failed to create template for remediation request %v %q for machine %q in namespace %q within cluster %q", m.Spec.Remediation.TemplateRef.GroupVersionKind(), m.Spec.Remediation.TemplateRef.Name, t.Machine.Name, t.Machine.Namespace, m.Spec.ClusterName))
					return errList
				}

				// Set the Remediation Request to match the Machine name, the name is used to
				// guarantee uniqueness between runs. A Machine should only ever have a single
				// remediation object of a specific GVK created.
				//
				// NOTE: This doesn't guarantee uniqueness across different MHC objects watching
				// the same Machine, users are in charge of setting health checks and remediation properly.
				to.SetName(t.Machine.Name)

				logger.Info("Machine has failed health check, creating an external remediation request", "remediation request name", to.GetName(), "reason", condition.Reason, "message", condition.Message)
				// Create the external clone.
				if err := r.Client.Create(ctx, to); err != nil {
					v1beta1conditions.MarkFalse(m, clusterv1.ExternalRemediationRequestAvailableV1Beta1Condition, clusterv1.ExternalRemediationRequestCreationFailedV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

					conditions.Set(t.Machine, metav1.Condition{
						Type:    clusterv1.MachineExternallyRemediatedCondition,
						Status:  metav1.ConditionFalse,
						Reason:  clusterv1.MachineExternallyRemediatedRemediationRequestCreationFailedReason,
						Message: "Please check controller logs for errors",
					})
					errList = append(errList, pkgerrors.Wrapf(err, "error creating remediation request for machine %q in namespace %q within cluster %q", t.Machine.Name, t.Machine.Namespace, t.Machine.Spec.ClusterName))
					return errList
				}

				conditions.Set(t.Machine, metav1.Condition{
					Type:   clusterv1.MachineExternallyRemediatedCondition,
					Status: metav1.ConditionFalse,
					Reason: clusterv1.MachineExternallyRemediatedWaitingForRemediationReason,
				})
			} else if t.Machine.DeletionTimestamp.IsZero() { // Only setting the OwnerRemediated conditions when machine is not already in deletion.
				logger.Info("Machine has failed health check, marking for remediation", "reason", condition.Reason, "message", condition.Message)
				// NOTE: MHC is responsible for creating MachineOwnerRemediatedCondition if missing or to trigger another remediation if the previous one is completed;
				// instead, if a remediation is in already progress, the remediation owner is responsible for completing the process and MHC should not overwrite the condition.
				if !v1beta1conditions.Has(t.Machine, clusterv1.MachineOwnerRemediatedV1Beta1Condition) || v1beta1conditions.IsTrue(t.Machine, clusterv1.MachineOwnerRemediatedV1Beta1Condition) {
					v1beta1conditions.MarkFalse(t.Machine, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "")
				}

				if ownerRemediatedCondition := conditions.Get(t.Machine, clusterv1.MachineOwnerRemediatedCondition); ownerRemediatedCondition == nil || ownerRemediatedCondition.Status == metav1.ConditionTrue {
					conditions.Set(t.Machine, metav1.Condition{
						Type:    clusterv1.MachineOwnerRemediatedCondition,
						Status:  metav1.ConditionFalse,
						Reason:  clusterv1.MachineOwnerRemediatedWaitingForRemediationReason,
						Message: "Waiting for remediation",
					})
				}
			}
		}

		patchOpts := []patch.Option{
			patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
				clusterv1.MachineHealthCheckSucceededV1Beta1Condition,
				// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
			}},
			patch.WithOwnedConditions{Conditions: []string{
				clusterv1.MachineHealthCheckSucceededCondition,
				// Note: intentionally leaving out OwnerRemediated condition which is mostly controlled by the owner.
				// (Same for ExternallyRemediated condition)
			}},
		}
		if err := t.patchHelper.Patch(ctx, t.Machine, patchOpts...); err != nil {
			errList = append(errList, pkgerrors.Wrapf(err, "failed to patch unhealthy machine status for machine: %s/%s", t.Machine.Namespace, t.Machine.Name))
			continue
		}
		r.recorder.Eventf(
			t.Machine,
			corev1.EventTypeNormal,
			EventMachineMarkedUnhealthy,
			"Machine %s has been marked as unhealthy by %s",
			klog.KObj(t.Machine),
			klog.KObj(t.MHC),
		)
	}
	return errList
}
```

{{< /details >}}

Up to here, every condition was set only on MHC's copy of the Machine. `patchHealthyTargets` and `patchUnhealthyTargets` are where they reach the API server.

**Healthy Machines.** `healthCheckTargets` already set `HealthCheckSucceeded` to True, and `patchHealthyTargets` patches it. If the MHC uses external remediation and a request still exists for the Machine, it deletes the request. That is how an external remediation ends.

**Unhealthy Machines.** For each one, `patchUnhealthyTargets`:

1. Doesn't remediate if the Machine or its Cluster is paused; it only logs, and step 4 still runs. This is a second guard: paused Machines were already dropped in `getTargetsFromMHC`, and a paused Cluster stops `Reconcile` early.
2. With `templateRef`, creates the external remediation request (see [External remediation](#external-remediation)).
3. Otherwise, if the Machine isn't already deleting, sets `OwnerRemediated=False` with `WaitingForRemediation`, but only if the condition is missing or True. If it is already False, the owner is working on it (e.g. "Machine is deleting" or `RemediationDeferred`), so MHC leaves it alone.
4. Patches the Machine and emits a `MachineMarkedUnhealthy` event.

Both functions tell the patch helper that MHC owns `HealthCheckSucceeded`, and leave `OwnerRemediated` out on purpose. The comment says that one "is mostly controlled by the owner": MHC creates it, and the MachineSet or KubeadmControlPlane moves it along. Because MHC doesn't own it, its patch can't force its value over a change the owner just made.

## Who actually replaces the Machine

MHC stops at `OwnerRemediated=False`. The Machine's owner takes it from there: the MachineSet for workers, the KubeadmControlPlane for control plane Machines. Both look for Machines with `HealthCheckSucceeded=False` and `OwnerRemediated=False`, and both delete the old Machine first and create the replacement afterwards.

### MachineSet

{{< details summary="`machineset_controller.go` L1752–1964: reconcileUnhealthyMachines" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machineset/machineset_controller.go#L1752-L1964)

```go
func (r *Reconciler) reconcileUnhealthyMachines(ctx context.Context, s *scope) (ctrl.Result, error) {
	cluster := s.cluster
	ms := s.machineSet
	machines := s.machines
	owner := s.owningMachineDeployment
	log := ctrl.LoggerFrom(ctx)

	// Remove OwnerRemediated condition from Machines that have HealthCheckSucceeded condition true
	// and OwnerRemediated condition false
	errList := []error{}
	for _, m := range machines {
		if !m.DeletionTimestamp.IsZero() {
			continue
		}

		shouldCleanupV1Beta1 := v1beta1conditions.IsTrue(m, clusterv1.MachineHealthCheckSucceededV1Beta1Condition) && v1beta1conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedV1Beta1Condition)
		shouldCleanup := conditions.IsTrue(m, clusterv1.MachineHealthCheckSucceededCondition) && conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedCondition)

		if !shouldCleanupV1Beta1 && !shouldCleanup {
			continue
		}

		patchHelper, err := patch.NewHelper(m, r.Client)
		if err != nil {
			errList = append(errList, err)
			continue
		}

		if shouldCleanupV1Beta1 {
			v1beta1conditions.Delete(m, clusterv1.MachineOwnerRemediatedV1Beta1Condition)
		}

		if shouldCleanup {
			conditions.Delete(m, clusterv1.MachineOwnerRemediatedCondition)
		}

		if err := patchHelper.Patch(ctx, m, patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
			clusterv1.MachineOwnerRemediatedV1Beta1Condition,
		}}, patch.WithOwnedConditions{Conditions: []string{
			clusterv1.MachineOwnerRemediatedCondition,
		}}); err != nil {
			errList = append(errList, err)
		}
	}
	if len(errList) > 0 {
		return ctrl.Result{}, pkgerrors.Wrapf(kerrors.NewAggregate(errList), "failed to remove OwnerRemediated condition from healhty Machines")
	}

	// Calculates the Machines to be remediated.
	// Note: Machines already deleting are not included, there is no need to trigger remediation for them again.
	machinesToRemediate := collections.FromMachines(machines...).Filter(collections.IsUnhealthyAndOwnerRemediated, collections.Not(collections.HasDeletionTimestamp)).UnsortedList()

	// If there are no machines to remediate return early.
	if len(machinesToRemediate) == 0 {
		return ctrl.Result{}, nil
	}

	// Calculate how many in flight machines we should remediate.
	// By default, we allow all machines to be remediated at the same time.
	maxInFlight := math.MaxInt

	// If the MachineSet is part of a MachineDeployment, only allow remediations if
	// it's the desired revision.
	// If the owning MachineDeployment is not found, skip revision and MaxInFlight checks
	// and fall through to the default behavior (all machines can be remediated at once).
	if isDeploymentChild(ms) && owner != nil {
		if owner.Annotations[clusterv1.RevisionAnnotation] != ms.Annotations[clusterv1.RevisionAnnotation] {
			// MachineSet is part of a MachineDeployment but isn't the current revision, no remediations allowed.
			// Note: While remediation won't delete these Machines deleteMachines or startMoveMachines will delete
			// them as part of the rollout. After that deletion the MD controller will scale up the new MS and then
			// a new Machine will be created accordingly.
			if err := patchMachineConditions(ctx, r.Client, machinesToRemediate, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  clusterv1.MachineSetMachineCannotBeRemediatedReason,
				Message: "Machine won't be remediated because it is pending removal due to rollout",
			}, nil); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}

		if owner.Spec.Remediation.MaxInFlight != nil {
			var err error
			replicas := int(ptr.Deref(owner.Spec.Replicas, 1))
			maxInFlight, err = intstr.GetScaledValueFromIntOrPercent(owner.Spec.Remediation.MaxInFlight, replicas, true)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to calculate maxInFlight to remediate machines: %v", err)
			}
			log = log.WithValues("maxInFlight", maxInFlight, "replicas", replicas)
		}
	}

	// Update maxInFlight based on remediations that are in flight.
	// A Machine has a remediation in flight when Machine's OwnerRemediated condition
	// reports that remediation has been completed and the Machine has been deleted.
	for _, m := range machines {
		if !m.DeletionTimestamp.IsZero() {
			if c := conditions.Get(m, clusterv1.MachineOwnerRemediatedCondition); c != nil && c.Status == metav1.ConditionFalse && c.Reason == clusterv1.MachineSetMachineRemediationMachineDeletingReason {
				// Remediation for this Machine has been triggered by this controller but it is still in flight,
				// i.e. it still goes through the deletion workflow and exists in etcd.
				maxInFlight--
			}
		}
	}

	// Check if we can remediate any machines.
	if maxInFlight <= 0 {
		// No tokens available to remediate machines.
		log.V(3).Info("Remediation strategy is set, and maximum in flight has been reached", "machinesToBeRemediated", len(machinesToRemediate))
		if err := patchMachineConditions(ctx, r.Client, machinesToRemediate, metav1.Condition{
			Type:    clusterv1.MachineOwnerRemediatedCondition,
			Status:  metav1.ConditionFalse,
			Reason:  clusterv1.MachineSetMachineRemediationDeferredReason,
			Message: fmt.Sprintf("Waiting because there are already too many remediations in progress (spec.strategy.remediation.maxInFlight is %s)", owner.Spec.Remediation.MaxInFlight),
		}, nil); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	// Sort the machines from newest to oldest.
	// We are trying to remediate machines failing to come up first because
	// there is a chance that they are not hosting any workloads (minimize disruption).
	sortMachinesToRemediate(machinesToRemediate)

	// Check if we should limit the in flight operations.
	if len(machinesToRemediate) > maxInFlight {
		log.V(5).Info("Remediation strategy is set, limiting in flight operations", "machinesToBeRemediated", len(machinesToRemediate))
		// We have more machines to remediate than tokens available.
		allMachinesToRemediate := machinesToRemediate
		machinesToRemediate = allMachinesToRemediate[:maxInFlight]
		machinesToDeferRemediation := allMachinesToRemediate[maxInFlight:]

		if err := patchMachineConditions(ctx, r.Client, machinesToDeferRemediation, metav1.Condition{
			Type:    clusterv1.MachineOwnerRemediatedCondition,
			Status:  metav1.ConditionFalse,
			Reason:  clusterv1.MachineSetMachineRemediationDeferredReason,
			Message: fmt.Sprintf("Waiting because there are already too many remediations in progress (spec.strategy.remediation.maxInFlight is %s)", owner.Spec.Remediation.MaxInFlight),
		}, nil); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Run preflight checks.
	preflightCheckErrMessages, err := r.runPreflightChecks(ctx, cluster, ms, "Machine remediation")
	if err != nil || len(preflightCheckErrMessages) > 0 {
		if err != nil {
			// If err is not nil use that as the preflightCheckErrMessage
			preflightCheckErrMessages = append(preflightCheckErrMessages, err.Error())
		}

		listMessages := make([]string, len(preflightCheckErrMessages))
		for i, msg := range preflightCheckErrMessages {
			listMessages[i] = fmt.Sprintf("* %s", msg)
		}

		// PreflightChecks did not pass. Update the MachineOwnerRemediated condition on the unhealthy Machines with
		// WaitingForRemediationReason reason.
		if patchErr := patchMachineConditions(ctx, r.Client, machinesToRemediate, metav1.Condition{
			Type:    clusterv1.MachineOwnerRemediatedCondition,
			Status:  metav1.ConditionFalse,
			Reason:  clusterv1.MachineSetMachineRemediationDeferredReason,
			Message: strings.Join(listMessages, "\n"),
		}, &clusterv1.Condition{
			Type:     clusterv1.MachineOwnerRemediatedV1Beta1Condition,
			Status:   corev1.ConditionFalse,
			Reason:   clusterv1.WaitingForRemediationV1Beta1Reason,
			Severity: clusterv1.ConditionSeverityWarning,
			Message:  strings.Join(preflightCheckErrMessages, "; "),
		}); patchErr != nil {
			return ctrl.Result{}, kerrors.NewAggregate([]error{err, patchErr})
		}

		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: preflightFailedRequeueAfter}, nil
	}

	// PreflightChecks passed, so it is safe to remediate unhealthy machines by deleting them.

	// Note: We intentionally patch the Machines before we delete them to make this code reentrant.
	// If we delete the Machine first, the Machine would be filtered out on next reconcile because
	// it has a deletionTimestamp so it would never get the condition.
	// Instead if we set the condition but the deletion does not go through on next reconcile either the
	// condition will be fixed/updated or the Machine deletion will be retried.
	if err := patchMachineConditions(ctx, r.Client, machinesToRemediate, metav1.Condition{
		Type:    clusterv1.MachineOwnerRemediatedCondition,
		Status:  metav1.ConditionFalse,
		Reason:  clusterv1.MachineSetMachineRemediationMachineDeletingReason,
		Message: "Machine is deleting",
	}, &clusterv1.Condition{
		Type:   clusterv1.MachineOwnerRemediatedV1Beta1Condition,
		Status: corev1.ConditionTrue,
	}); err != nil {
		return ctrl.Result{}, err
	}
	var errs []error
	for _, m := range machinesToRemediate {
		if err := r.Client.Delete(ctx, m); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, pkgerrors.Wrapf(err, "failed to delete Machine %s", klog.KObj(m)))
		}
		// Note: We intentionally log after Delete because we want this log line to show up only after DeletionTimestamp has been set.
		// Also, setting DeletionTimestamp doesn't mean the Machine is actually deleted (deletion takes some time).
		log.Info(fmt.Sprintf("Deleting Machine %s (remediating unhealthy Machine)", m.Name), "Machine", klog.KObj(m), "reason", "Remediation")
	}
	if len(errs) > 0 {
		return ctrl.Result{}, pkgerrors.Wrapf(kerrors.NewAggregate(errs), "failed to delete unhealthy Machines")
	}

	return ctrl.Result{}, nil
}
```

{{< /details >}}

`reconcileUnhealthyMachines` runs at the start of every MachineSet reconcile, before `syncReplicas`. It:

1. Removes `OwnerRemediated` from Machines that are healthy again.
2. Collects the Machines to remediate: `HealthCheckSucceeded=False`, `OwnerRemediated=False`, and not already deleting.
3. Does nothing if the MachineSet belongs to a MachineDeployment but isn't its current revision. The rollout will delete those Machines anyway.
4. Limits how many are remediated at once with the MachineDeployment's `spec.remediation.maxInFlight`, a number or a percentage of replicas. It is unlimited by default. Machines already deleting for a remediation use up the budget, and the rest wait with `RemediationDeferred`. Machines with the `remediate-machine` annotation go first, then the newest ones, because a Machine that never came up is less likely to be running workloads.
5. Runs the preflight checks (the `MachineSetPreflightChecks` feature gate, on by default). The control plane must not be provisioning or upgrading, and the versions must not skew. If a check fails, it tries again in 15 seconds.
6. Sets `OwnerRemediated` to "Machine is deleting", then deletes the Machines. The condition goes first so that, if the delete fails, the next reconcile still finds the Machine and retries.

There is no step that creates the replacement. `syncReplicas` does that, and it counts deleting Machines as replicas. So the new Machine is created only after the old one is fully gone, which means the whole `reconcileDelete` from the [Machine post](/posts/capi-machine/) happens first: drain, the infrastructure, the Node. Until then the MachineSet is one Machine short.

### KubeadmControlPlane

{{< details summary="`remediation.go` L54–375: reconcileUnhealthyMachines" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/remediation.go#L54-L375)

```go
func (r *Reconciler) reconcileUnhealthyMachines(ctx context.Context, controlPlane *pkg.ControlPlane) (ret ctrl.Result, retErr error) {
	log := ctrl.LoggerFrom(ctx)

	// Cleanup pending remediation actions not completed for any reasons (e.g. number of current replicas is less or equal to 1)
	// if the underlying machine is now back to healthy / not deleting.
	errList := []error{}
	for _, m := range controlPlane.Machines {
		if !m.DeletionTimestamp.IsZero() {
			continue
		}

		shouldCleanupV1Beta1 := v1beta1conditions.IsTrue(m, clusterv1.MachineHealthCheckSucceededV1Beta1Condition) && v1beta1conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedV1Beta1Condition)
		shouldCleanup := conditions.IsTrue(m, clusterv1.MachineHealthCheckSucceededCondition) && conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedCondition)

		if !shouldCleanupV1Beta1 && !shouldCleanup {
			continue
		}

		patchHelper, err := patch.NewHelper(m, r.Client)
		if err != nil {
			errList = append(errList, err)
			continue
		}

		if shouldCleanupV1Beta1 {
			v1beta1conditions.Delete(m, clusterv1.MachineOwnerRemediatedV1Beta1Condition)
		}

		if shouldCleanup {
			conditions.Delete(m, clusterv1.MachineOwnerRemediatedCondition)
		}

		if err := patchHelper.Patch(ctx, m, patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
			clusterv1.MachineOwnerRemediatedV1Beta1Condition,
		}}, patch.WithOwnedConditions{Conditions: []string{
			clusterv1.MachineOwnerRemediatedCondition,
		}}); err != nil {
			errList = append(errList, err)
		}
	}
	if len(errList) > 0 {
		return ctrl.Result{}, kerrors.NewAggregate(errList)
	}

	// Cleanup stale RemediationInProgressAnnotation annotations.
	// Check if the annotation is stale; this might happen in case there is a crash in the controller in between
	// when a new Machine is created and the annotation is eventually removed from KCP via defer patch at the end
	// of KCP reconcile.
	if cleanedUpAnnotation, err := r.cleanupRemediationInProgressAnnotation(ctx, controlPlane); err != nil || cleanedUpAnnotation {
		// Technically there is no need to requeue here. KCP patch above triggers reconciliation. But we have to return a non-zero Result so reconcile above returns.
		return ctrl.Result{RequeueAfter: time.Second}, err // RequeueAfter should be at least 1s, because controller rate limiter is using 1s.
	}

	// Gets all machines that have `MachineHealthCheckSucceeded=False` (indicating a problem was detected on the machine)
	// and `MachineOwnerRemediated` is false, indicating that this controller is responsible for performing remediation.
	machinesToBeRemediated := controlPlane.MachinesToBeRemediatedByKCP()

	// If there are no machines to remediated, return so KCP can proceed with other operations (ctrl.Result nil).
	if len(machinesToBeRemediated) == 0 {
		return ctrl.Result{}, nil
	}

	// Select the machine to be remediated, which is the oldest machine to be remediated not yet provisioned (if any)
	// or the oldest machine to be remediated.
	//
	// NOTE: The current solution is considered acceptable for the most frequent use case (only one machine to be remediated),
	// however, in the future this could potentially be improved for the scenario where more than one machine to be remediated exists
	// by considering which machine has lower impact on etcd quorum.
	machineToBeRemediated := getMachineToBeRemediated(machinesToBeRemediated, controlPlane.IsEtcdManaged())
	if machineToBeRemediated == nil {
		return ctrl.Result{}, pkgerrors.New("failed to find a Machine to remediate within unhealthy Machines")
	}

	// Returns if the machine is in the process of being deleted.
	if !machineToBeRemediated.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var initialized bool
	if ptr.Deref(controlPlane.KCP.Status.Initialization.ControlPlaneInitialized, false) {
		initialized = true
	}
	log = log.WithValues("Machine", klog.KObj(machineToBeRemediated), "initialized", initialized)

	// Returns if another remediation is in progress but the new Machine is not yet created.
	// Note: This condition is checked after we check for machines to be remediated and if machineToBeRemediated
	// is not being deleted to avoid unnecessary logs if no further remediation should be done.
	if _, ok := controlPlane.KCP.Annotations[controlplanev1.RemediationInProgressAnnotation]; ok {
		log.Info("Another remediation is already in progress. Skipping remediation.")
		return ctrl.Result{}, nil
	}

	patchHelper, err := patch.NewHelper(machineToBeRemediated, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}

	defer func() {
		// Always attempt to Patch the Machine conditions after each reconcileUnhealthyMachines.
		if err := patchHelper.Patch(ctx, machineToBeRemediated,
			patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
				clusterv1.MachineOwnerRemediatedV1Beta1Condition,
			}},
			patch.WithOwnedConditions{Conditions: []string{
				clusterv1.MachineOwnerRemediatedCondition,
			}},
		); err != nil {
			log.Error(err, "Failed to patch control plane Machine", "Machine", machineToBeRemediated.Name)
			if retErr == nil {
				retErr = pkgerrors.Wrapf(err, "failed to patch control plane Machine %s", machineToBeRemediated.Name)
			}
		}
	}()

	// Before starting remediation, run preflight checks in order to verify it is safe to remediate.
	// If any of the following checks fails, we'll surface the reason in the MachineOwnerRemediated condition.

	if features.Gates.Enabled(features.ClusterTopology) && controlPlane.Cluster.Spec.Topology.IsDefined() {
		// Skip remediation when we expect an upgrade to be propagated from the cluster topology.
		// NOTE: in case the cluster is performing an upgrade, allow remediation of machines for the intermediate step.
		hasSameVersionOfCurrentUpgradeStep := false
		if version, ok := controlPlane.Cluster.GetAnnotations()[clusterv1.ClusterTopologyUpgradeStepAnnotation]; ok && version != "" {
			hasSameVersionOfCurrentUpgradeStep = version == controlPlane.KCP.Spec.Version
		}

		if controlPlane.Cluster.Spec.Topology.Version != controlPlane.KCP.Spec.Version && !hasSameVersionOfCurrentUpgradeStep {
			v := controlPlane.Cluster.Spec.Topology.Version
			if version, ok := controlPlane.Cluster.GetAnnotations()[clusterv1.ClusterTopologyUpgradeStepAnnotation]; ok && version != "" {
				v = version
			}
			message := fmt.Sprintf("KubeadmControlPlane can't remediate while waiting for a version upgrade to %s to be propagated from Cluster.spec.topology", v)
			log.Info(fmt.Sprintf("A control plane machine needs remediation, but %s. Skipping remediation", message))
			v1beta1conditions.MarkFalse(machineToBeRemediated,
				clusterv1.MachineOwnerRemediatedV1Beta1Condition,
				clusterv1.WaitingForRemediationV1Beta1Reason,
				clusterv1.ConditionSeverityWarning,
				"%s", message)

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationDeferredReason,
				Message: message,
			})

			return ctrl.Result{}, nil
		}
	}

	// Check if KCP is allowed to remediate considering retry limits:
	// - Remediation cannot happen because retryPeriod is not yet expired.
	// - KCP already reached MaxRetries limit.
	remediationTime := time.Now().UTC()
	remediationInProgressData, canRemediate, err := r.checkRetryLimits(log, machineToBeRemediated, controlPlane, remediationTime)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !canRemediate {
		// NOTE: log lines and conditions surfacing why it is not possible to remediate are set by checkRetryLimits.
		return ctrl.Result{}, nil
	}

	if ptr.Deref(controlPlane.KCP.Status.Initialization.ControlPlaneInitialized, false) {
		// Executes checks that apply only if the control plane is already initialized; in this case KCP can
		// remediate only if it can safely assume that the operation preserves the operation state of the
		// existing cluster (or at least it doesn't make it worse).

		// The cluster MUST have more than one replica, because this is the smallest cluster size that allows any etcd failure tolerance.
		if controlPlane.Machines.Len() <= 1 {
			log.Info("A control plane machine needs remediation, but the number of current replicas is less or equal to 1. Skipping remediation", "replicas", controlPlane.Machines.Len())
			v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "KubeadmControlPlane can't remediate if current replicas are less or equal to 1")

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineCannotBeRemediatedReason,
				Message: "KubeadmControlPlane can't remediate if current replicas are less or equal to 1",
			})
			return ctrl.Result{}, nil
		}

		// The cluster MUST NOT have healthy machines still being provisioned. This rule prevents KCP taking actions while the cluster is in a transitional state.
		if controlPlane.HasHealthyMachineStillProvisioning() {
			log.Info("A control plane machine needs remediation, but there are other control-plane machines being provisioned. Skipping remediation")
			v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "KubeadmControlPlane waiting for control plane machine provisioning to complete before triggering remediation")

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationDeferredReason,
				Message: "KubeadmControlPlane waiting for control plane Machine provisioning to complete before triggering remediation",
			})
			return ctrl.Result{}, nil
		}

		// The cluster MUST have no machines with a deletion timestamp. This rule prevents KCP taking actions while the cluster is in a transitional state.
		if controlPlane.HasDeletingMachine() {
			log.Info("A control plane machine needs remediation, but there are other control-plane machines being deleted. Skipping remediation")
			v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "KubeadmControlPlane waiting for control plane machine deletion to complete before triggering remediation")

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationDeferredReason,
				Message: "KubeadmControlPlane waiting for control plane Machine deletion to complete before triggering remediation",
			})
			return ctrl.Result{}, nil
		}

		// If etcd is managed, remediation is not possible if for any reason the etcdMember list is not populated at this stage.
		// Note: also checking NodeListError for extra safety (even if, when NodeListError also etcdMember list is empty)
		// Note: if etcd is not managed, KCP does not populate the etcdMember list.
		if controlPlane.IsEtcdManaged() && (len(controlPlane.EtcdMembers) == 0 || controlPlane.NodeListError != nil) {
			log.Info("A control plane machine needs remediation, but unable to check etcd cluster health before remediation. Skipping remediation")
			v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "Failed to check etcd cluster health before remediation")

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationDeferredReason,
				Message: "Failed to check etcd cluster health before remediation",
			})
			return ctrl.Result{}, nil
		}

		// At this point we can assume that:
		// - There are Machines to be remediated, remediation is possible because there is more than one control plane Machine,
		//   and remediation is allowed by remediation settings (e.g. retry limits).
		// - No other operations are in progress on control plane Machines:
		//   - There is no another remediation in progress
		//   - There are no Machines still provisioning or deleting
		//
		// Once all the preconditions of remediating a Machine are met, KCP should assess the potential effects of this operation.
		//
		// Most specifically, before deleting the Machine to be remediated, KCP should determine if this operation
		// is going to leave the K8s control plane components and the etcd cluster in operational state or not.
		//
		// NOTE: A similar check will be performed again right before removing the etcd member/removing the pre-terminate hook
		// at the end of the deletion process for control plane Machines.
		if !r.canSafelyRemediateMachine(ctx, controlPlane, machineToBeRemediated) {
			log.Info("A control plane Machine needs remediation, but removing this Machine could result in loosing Kubernetes control plane components or in etcd quorum loss. Skipping remediation")
			v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.WaitingForRemediationV1Beta1Reason, clusterv1.ConditionSeverityWarning, "KubeadmControlPlane can't remediate this Machine because this could result in loosing Kubernetes control plane components or in etcd quorum loss")

			conditions.Set(machineToBeRemediated, metav1.Condition{
				Type:    clusterv1.MachineOwnerRemediatedCondition,
				Status:  metav1.ConditionFalse,
				Reason:  controlplanev1.KubeadmControlPlaneMachineCannotBeRemediatedReason,
				Message: "KubeadmControlPlane can't remediate this Machine because this could result in loosing Kubernetes control plane components or in etcd quorum loss",
			})
			return ctrl.Result{}, nil
		}

		// If the machine that is about to be deleted is the etcd leader, move it to the newest member available.
		if controlPlane.IsEtcdManaged() {
			workloadCluster, err := controlPlane.GetWorkloadCluster(ctx)
			if err != nil {
				log.Error(err, "Failed to create client to workload cluster")
				return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to create client to workload cluster")
			}
			if err := r.forwardEtcdLeadership(ctx, workloadCluster, controlPlane, machineToBeRemediated); err != nil {
				v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.RemediationFailedV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

				conditions.Set(machineToBeRemediated, metav1.Condition{
					Type:    clusterv1.MachineOwnerRemediatedCondition,
					Status:  metav1.ConditionFalse,
					Reason:  controlplanev1.KubeadmControlPlaneMachineCannotBeRemediatedReason,
					Message: err.Error(),
				})
				return ctrl.Result{}, err
			}

			// NOTE: etcd member removal will be performed by the kcp-cleanup hook after machine completes drain & all volumes are detached.
		}
	}

	// Start remediating the unhealthy control plane machine by deleting it.
	// A new machine will come up completing the operation as part of the regular reconcile.
	if deletedMachine, err := r.machineClientWithDeleteResponse.Delete(ctx, machineToBeRemediated); err != nil {
		v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.RemediationFailedV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

		conditions.Set(machineToBeRemediated, metav1.Condition{
			Type:    clusterv1.MachineOwnerRemediatedCondition,
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationInternalErrorReason,
			Message: "Please check controller logs for errors",
		})
		return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to delete unhealthy machine %s", machineToBeRemediated.Name)
	} else if deletedMachine != nil {
		r.controller.DeferNextReconcileUntilCacheUpToDate(controlPlane.KCP, capicontrollerutil.StructuredObject(clusterv1.GroupVersion, "Machine"), deletedMachine.GetResourceVersion())
	}

	// Surface the operation is in progress.
	// Note: We intentionally log after Delete because we want this log line to show up only after DeletionTimestamp has been set.
	// Also, setting DeletionTimestamp doesn't mean the Machine is actually deleted (deletion takes some time).
	log.WithValues(controlPlane.StatusToLogKeyAndValues(nil, machineToBeRemediated)...).
		Info(fmt.Sprintf("Deleting Machine %s (remediating unhealthy Machine)", machineToBeRemediated.Name), "reason", "Remediation")
	v1beta1conditions.MarkFalse(machineToBeRemediated, clusterv1.MachineOwnerRemediatedV1Beta1Condition, clusterv1.RemediationInProgressV1Beta1Reason, clusterv1.ConditionSeverityWarning, "")

	conditions.Set(machineToBeRemediated, metav1.Condition{
		Type:    clusterv1.MachineOwnerRemediatedCondition,
		Status:  metav1.ConditionFalse,
		Reason:  controlplanev1.KubeadmControlPlaneMachineRemediationMachineDeletingReason,
		Message: "Machine is deleting",
	})

	// Prepare the info for tracking the remediation progress into the RemediationInProgressAnnotation.
	remediationInProgressValue, err := remediationInProgressData.Marshal()
	if err != nil {
		return ctrl.Result{}, err
	}

	// Set annotations tracking remediation details so they can be picked up by the machine
	// that will be created as part of the scale up action that completes the remediation.
	// Note: If this call fails we won't be tracking remediation history correctly, but in any case KCP
	// will wait for the deletion we triggered above to complete. As this should rarely happen, this is considered acceptable.
	if err := r.addRemediationInProgressAnnotation(ctx, controlPlane.KCP, remediationInProgressValue); err != nil {
		return ctrl.Result{}, err
	}

	// Technically there is no need to requeue here. Machine deletion above triggers reconciliation. But we have to return a non-zero Result so reconcile above returns.
	return ctrl.Result{RequeueAfter: time.Second}, nil // RequeueAfter should be at least 1s, because controller rate limiter is using 1s.
}
```

{{< /details >}}

{{< details summary="`remediation.go` L650–691: canSafelyRemediateMachine" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/remediation.go#L650-L691)

```go
func (r *Reconciler) canSafelyRemediateMachine(ctx context.Context, controlPlane *pkg.ControlPlane, machineToBeRemediated *clusterv1.Machine) bool {
	log := ctrl.LoggerFrom(ctx)

	// In order to determine if remediation a Machine will leave the Kubernetes control plane components and the etcd cluster in operational state or not,
	// KCP must determine how the list of Machines after remediation and consider the health of the corresponding Kubernetes control plane components/etcd members.
	//
	// Target list of Machines will have current Machines -1 Machine (the machineToBeRemediated).
	// As a consequence:
	// - Kubernetes control plane components on the Machine being remediated is going to be deleted, no Kubernetes control plane components are going to be added.
	kubernetesControlPlaneToBeDeleted := machineToBeRemediated.Name
	addKubernetesControlPlane := false

	// Check id the target Kubernetes control plane will have at least one set of operational Kubernetes control plane components.
	if !r.targetKubernetesControlPlaneComponentsHealthy(ctx, controlPlane, addKubernetesControlPlane, kubernetesControlPlaneToBeDeleted) {
		return false
	}

	// If etcd is not managed, no other checks are required.
	if !controlPlane.IsEtcdManaged() {
		return true
	}

	// etcd member on the Machine being remediated is going to be deleted, no etcd member are going to be added.
	etcdMemberToBeDeleted := r.tryGetEtcdMemberName(ctx, controlPlane, machineToBeRemediated)
	addEtcdMember := false

	// If it was not possible to get the name of the etcd member hosted on this machine, no other checks can be performed.
	// NOTE: it is not possible to determine if an etcd member for this machine will never show up due to the issue on the machine being remediated,
	// or if it will show up later. In this case KCP continue with remediation, which is considered as user intent
	// (no matter if expressed as MHC configuration or via the manual remediation annotation).
	// Note: reconcile reconcilePreTerminateHook will try to perform this check again.
	if etcdMemberToBeDeleted == "" {
		return true
	}

	// Check target etcd cluster.
	if len(controlPlane.EtcdMembers) == 0 {
		log.Info("cannot check etcd cluster health before remediation, etcd member list is empty")
		return false
	}
	return r.targetEtcdClusterHealthy(ctx, controlPlane, addEtcdMember, etcdMemberToBeDeleted)
}
```

{{< /details >}}

KCP's `reconcileUnhealthyMachines` runs in the middle of its reconcile, before rollouts and scaling. A control plane Machine runs etcd and the API server, so it is much more careful than the MachineSet:

1. Removes `OwnerRemediated` from Machines that are healthy again.
2. Picks one Machine. KCP remediates one at a time: the `remediate-machine` annotation first, then a Machine without a Node, then one with an unhealthy etcd member or control plane pod, then the oldest. If the KCP has the `controlplane.cluster.x-k8s.io/remediation-in-progress` annotation, another remediation isn't finished yet, so it waits.
3. Waits if a ClusterClass version upgrade still has to reach the KCP.
4. Checks the retry limits. If the Machine became unhealthy within `minHealthyPeriodSeconds` (1 hour by default) of the last remediation, KCP treats it as a retry of the same problem. Retries wait `retryPeriodSeconds` (0 by default) and stop after `maxRetry` (unlimited by default).
5. If the control plane is initialized, it also requires:
   - more than one control plane Machine, so a single-node control plane is never remediated
   - no other Machine still provisioning or deleting
   - a known etcd member list
   - `canSafelyRemediateMachine`: without this Machine, there is still a healthy set of control plane components and etcd keeps quorum
6. Moves etcd leadership off the Machine, if it is the leader.
7. Deletes the Machine, sets `OwnerRemediated` to "Machine is deleting", and writes the `remediation-in-progress` annotation on the KCP.

The replacement comes from the normal scale-up. The scale-up preflight checks wait until the deleting Machine is gone, then KCP is one Machine short of `replicas` and creates one. The annotation moves to the new Machine as `controlplane.cluster.x-k8s.io/remediation-for`, which is what step 4 reads the next time.

In my lab the control plane is Kamaji, which has no Machines, so only the MachineSet path applies there.

### External remediation

{{< details summary="`machinehealthcheck_controller.go` L483–551: templateRef branch of patchUnhealthyTargets" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L483-L551)

```go
			if m.Spec.Remediation.TemplateRef.IsDefined() {
				// If external remediation request already exists,
				// return early
				if r.externalRemediationRequestExists(ctx, m, t.Machine.Name) {
					return errList
				}

				cloneOwnerRef := &metav1.OwnerReference{
					APIVersion: clusterv1.GroupVersion.String(),
					Kind:       "Machine",
					Name:       t.Machine.Name,
					UID:        t.Machine.UID,
				}

				from, err := external.Get(ctx, r.Client, m.Spec.Remediation.TemplateRef.ToObjectReference(m.Namespace))
				if err != nil {
					v1beta1conditions.MarkFalse(m, clusterv1.ExternalRemediationTemplateAvailableV1Beta1Condition, clusterv1.ExternalRemediationTemplateNotFoundV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

					conditions.Set(t.Machine, metav1.Condition{
						Type:    clusterv1.MachineExternallyRemediatedCondition,
						Status:  metav1.ConditionFalse,
						Reason:  clusterv1.MachineExternallyRemediatedRemediationTemplateNotFoundReason,
						Message: fmt.Sprintf("Error retrieving remediation template %s %s", m.Spec.Remediation.TemplateRef.Kind, klog.KRef(m.Namespace, m.Spec.Remediation.TemplateRef.Name)),
					})
					errList = append(errList, pkgerrors.Wrapf(err, "error retrieving remediation template %v %q for machine %q in namespace %q within cluster %q", m.Spec.Remediation.TemplateRef.GroupVersionKind(), m.Spec.Remediation.TemplateRef.Name, t.Machine.Name, t.Machine.Namespace, m.Spec.ClusterName))
					return errList
				}

				generateTemplateInput := &external.GenerateTemplateInput{
					Template:    from,
					TemplateRef: m.Spec.Remediation.TemplateRef.ToObjectReference(m.Namespace),
					Namespace:   t.Machine.Namespace,
					ClusterName: t.Machine.Spec.ClusterName,
					OwnerRef:    cloneOwnerRef,
				}
				to, err := external.GenerateTemplate(generateTemplateInput)
				if err != nil {
					errList = append(errList, pkgerrors.Wrapf(err, "failed to create template for remediation request %v %q for machine %q in namespace %q within cluster %q", m.Spec.Remediation.TemplateRef.GroupVersionKind(), m.Spec.Remediation.TemplateRef.Name, t.Machine.Name, t.Machine.Namespace, m.Spec.ClusterName))
					return errList
				}

				// Set the Remediation Request to match the Machine name, the name is used to
				// guarantee uniqueness between runs. A Machine should only ever have a single
				// remediation object of a specific GVK created.
				//
				// NOTE: This doesn't guarantee uniqueness across different MHC objects watching
				// the same Machine, users are in charge of setting health checks and remediation properly.
				to.SetName(t.Machine.Name)

				logger.Info("Machine has failed health check, creating an external remediation request", "remediation request name", to.GetName(), "reason", condition.Reason, "message", condition.Message)
				// Create the external clone.
				if err := r.Client.Create(ctx, to); err != nil {
					v1beta1conditions.MarkFalse(m, clusterv1.ExternalRemediationRequestAvailableV1Beta1Condition, clusterv1.ExternalRemediationRequestCreationFailedV1Beta1Reason, clusterv1.ConditionSeverityError, "%s", err.Error())

					conditions.Set(t.Machine, metav1.Condition{
						Type:    clusterv1.MachineExternallyRemediatedCondition,
						Status:  metav1.ConditionFalse,
						Reason:  clusterv1.MachineExternallyRemediatedRemediationRequestCreationFailedReason,
						Message: "Please check controller logs for errors",
					})
					errList = append(errList, pkgerrors.Wrapf(err, "error creating remediation request for machine %q in namespace %q within cluster %q", t.Machine.Name, t.Machine.Namespace, t.Machine.Spec.ClusterName))
					return errList
				}

				conditions.Set(t.Machine, metav1.Condition{
					Type:   clusterv1.MachineExternallyRemediatedCondition,
					Status: metav1.ConditionFalse,
					Reason: clusterv1.MachineExternallyRemediatedWaitingForRemediationReason,
				})
```

{{< /details >}}

{{< details summary="`machinehealthcheck_controller.go` L810–832: getExternalRemediationRequest, externalRemediationRequestExists" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machinehealthcheck/machinehealthcheck_controller.go#L810-L832)

```go
func (r *Reconciler) getExternalRemediationRequest(ctx context.Context, m *clusterv1.MachineHealthCheck, machineName string) (*unstructured.Unstructured, error) {
	remediationRef := &corev1.ObjectReference{
		APIVersion: m.Spec.Remediation.TemplateRef.APIVersion,
		Kind:       strings.TrimSuffix(m.Spec.Remediation.TemplateRef.Kind, clusterv1.TemplateSuffix),
		Name:       machineName,
		Namespace:  m.Namespace,
	}
	remediationReq, err := external.Get(ctx, r.Client, remediationRef)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "failed to retrieve external remediation request object")
	}
	return remediationReq, nil
}

// externalRemediationRequestExists checks if the External Remediation Request is created
// for the machine.
func (r *Reconciler) externalRemediationRequestExists(ctx context.Context, m *clusterv1.MachineHealthCheck, machineName string) bool {
	remediationReq, err := r.getExternalRemediationRequest(ctx, m, machineName)
	if err != nil {
		return false
	}
	return remediationReq != nil
}
```

{{< /details >}}

The MachineSet and KubeadmControlPlane are the default. If the MHC has `spec.remediation.templateRef`, neither of them is involved: `patchUnhealthyTargets` takes the other branch, and remediation is handed to a controller outside Cluster API. For example, Metal3's `Metal3RemediationTemplate` reboots the bare-metal host instead of replacing it.

For each unhealthy target that isn't paused, MHC:

1. Checks whether a remediation request already exists for the Machine. If it does, MHC returns from the whole function, not only for this Machine, so the unhealthy Machines after it in the list aren't handled in this reconcile.
2. Reads the template. If it can't, the Machine gets `ExternallyRemediated=False` with `RemediationTemplateNotFound`, and MHC returns here too.
3. Creates the request from the template's `spec.template`. The Kind is the template's Kind without the `Template` suffix, the name is the Machine's name, and the Machine is its owner.
4. Sets `ExternallyRemediated=False` with `WaitingForRemediation` on the Machine.

MHC never sets `OwnerRemediated` in this branch. That's how the MachineSet and the KubeadmControlPlane stay out of it, but it also means none of their safety checks run. There is no `maxInFlight` and no etcd quorum check; only the MHC's circuit breaker applies. Whatever runs the request decides what remediation means and whether it is safe.

The request is cleaned up in two ways. When the Machine is healthy again, `patchHealthyTargets` deletes it. If the Machine is deleted instead, the owner reference lets Kubernetes garbage-collect it. Because the request is named after the Machine, there can only be one per Machine and Kind, so two MHCs watching the same Machine with the same template would share it.
