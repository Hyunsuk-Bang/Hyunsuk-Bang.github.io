+++
title = "Cluster API Machine controller"
date = 2026-12-17
draft = false
tags = ["kubernetes", "cluster-api", "homelab"]
description = ""
ShowToc = true
+++

## Reconcile, top to bottom

{{< details summary="`machine_controller.go` L186–286: Reconcile" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L186-L286)

```go
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (retres ctrl.Result, reterr error) {
	// Fetch the Machine instance
	m := &clusterv1.Machine{}
	if err := r.Client.Get(ctx, req.NamespacedName, m); err != nil {
		if apierrors.IsNotFound(err) {
			// Object not found, return.  Created objects are automatically garbage collected.
			// For additional cleanup logic use finalizers.
			return ctrl.Result{}, nil
		}

		// Error reading the object - requeue the request.
		return ctrl.Result{}, err
	}

	ctx = ctrl.LoggerInto(ctx, ctrl.LoggerFrom(ctx).WithValues("Cluster", klog.KRef(m.Namespace, m.Spec.ClusterName)))

	// AddOwners adds the owners of Machine as k/v pairs to the logger.
	// Specifically, it will add KubeadmControlPlane, MachineSet and MachineDeployment.
	ctx, _, err := logutil.AddOwners(ctx, r.Client, m)
	if err != nil {
		return ctrl.Result{}, err
	}

	cluster, err := util.GetClusterByName(ctx, r.Client, m.Namespace, m.Spec.ClusterName)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Add finalizer first if not set to avoid the race condition between init and delete.
	if finalizerAdded, err := finalizers.EnsureFinalizer(ctx, r.Client, m, clusterv1.MachineFinalizer); err != nil || finalizerAdded {
		return ctrl.Result{}, err
	}

	// Initialize the patch helper
	patchHelper, err := patch.NewHelper(m, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}

	if isPaused, requeue, err := paused.EnsurePausedCondition(ctx, r.Client, cluster, m); err != nil || isPaused || requeue {
		return ctrl.Result{}, err
	}

	s := &scope{
		cluster: cluster,
		machine: m,
	}

	//  If the Machine is controlled by a MachineSet, read it.
	s.owningMachineSet, err = r.getOwnerMachineSet(ctx, s.machine)
	if err != nil {
		return ctrl.Result{}, err
	}

	//  If the MachineSet is controlled by a MachineDeployment, get it as well.
	s.owningMachineDeployment, err = r.getOwnerMachineDeployment(ctx, s.owningMachineSet)
	if err != nil {
		return ctrl.Result{}, err
	}

	defer func() {
		updateRes := r.updateStatus(ctx, s)
		retres = util.LowestNonZeroResult(retres, updateRes)

		// Always attempt to patch the object and status after each reconciliation.
		// Patch ObservedGeneration only if the reconciliation completed successfully
		patchOpts := []patch.Option{}
		if reterr == nil {
			patchOpts = append(patchOpts, patch.WithStatusObservedGeneration{})
		}
		if err := patchMachine(ctx, patchHelper, m, patchOpts...); err != nil {
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()

	alwaysReconcile := []machineReconcileFunc{
		r.reconcileMachineOwnerAndLabels,
		r.reconcileBootstrap,
		r.reconcileInfrastructure,
		r.reconcileNode,
		r.reconcileCertificateExpiry,
	}

	// Handle deletion reconciliation loop.
	if !m.DeletionTimestamp.IsZero() {
		reconcileDelete := append(
			alwaysReconcile,
			r.reconcileDelete,
		)

		return doReconcile(ctx, reconcileDelete, s)
	}

	// Handle normal reconciliation loop.
	reconcileNormal := append(
		alwaysReconcile,
		r.reconcileInPlaceUpdate,
	)

	return doReconcile(ctx, reconcileNormal, s)
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L214–217: finalizer first" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L214-L217)

```go
	// Add finalizer first if not set to avoid the race condition between init and delete.
	if finalizerAdded, err := finalizers.EnsureFinalizer(ctx, r.Client, m, clusterv1.MachineFinalizer); err != nil || finalizerAdded {
		return ctrl.Result{}, err
	}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L261–285: the step lists" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L261-L285)

```go
	alwaysReconcile := []machineReconcileFunc{
		r.reconcileMachineOwnerAndLabels,
		r.reconcileBootstrap,
		r.reconcileInfrastructure,
		r.reconcileNode,
		r.reconcileCertificateExpiry,
	}

	// Handle deletion reconciliation loop.
	if !m.DeletionTimestamp.IsZero() {
		reconcileDelete := append(
			alwaysReconcile,
			r.reconcileDelete,
		)

		return doReconcile(ctx, reconcileDelete, s)
	}

	// Handle normal reconciliation loop.
	reconcileNormal := append(
		alwaysReconcile,
		r.reconcileInPlaceUpdate,
	)

	return doReconcile(ctx, reconcileNormal, s)
```

{{< /details >}}

Before any step runs, `Reconcile` reads the Machine and its Cluster and adds the `machine.cluster.x-k8s.io` finalizer if it's missing. When it adds the finalizer, it returns right away, and the update itself triggers the next reconcile. The finalizer has to come first: a Machine deleted before it had one would be removed by the API server at once, and the VM, the bootstrap config and the Node it had started would be left behind with nothing to clean them up.

Next, it stops if the Cluster or the Machine is paused. Otherwise it reads the owning MachineSet and MachineDeployment into `scope` and registers the deferred function that writes the status (see [After the steps](#after-the-steps-the-deferred-function)).

The steps come in two lists. `alwaysReconcile` runs in every reconciliation, even when the Machine is being deleted. A deleting Machine adds `reconcileDelete` at the end; any other Machine adds `reconcileInPlaceUpdate`. Both lists are run by `doReconcile`.

{{< details summary="`machine_controller.go` L373–393: doReconcile" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L373-L393)

```go
func doReconcile(ctx context.Context, phases []machineReconcileFunc, s *scope) (ctrl.Result, error) {
	res := ctrl.Result{}
	errs := []error{}
	for _, phase := range phases {
		// Call the inner reconciliation methods.
		phaseResult, err := phase(ctx, s)
		if err != nil {
			errs = append(errs, err)
		}
		if len(errs) > 0 {
			continue
		}
		res = util.LowestNonZeroResult(res, phaseResult)
	}

	if len(errs) > 0 {
		return ctrl.Result{}, kerrors.NewAggregate(errs)
	}

	return res, nil
}
```

{{< /details >}}

In the `doReconcile` function, we execute one function at a time and return the aggregated errors and the most urgent requeue. An error in one function doesn't block the next ones from running.

{{< details summary="`machine_controller.go` L396–450: scope" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L396-L450)

```go
type scope struct {
	// cluster is the Cluster object the Machine belongs to.
	// It is set at the beginning of the reconcile function.
	cluster *clusterv1.Cluster

	// machine is the Machine object. It is set at the beginning
	// of the reconcile function.
	machine *clusterv1.Machine

	// owningMachineSet return the MachineSet owning this machine.
	// Note: The value will be nil in case of stand-alone machines.
	owningMachineSet *clusterv1.MachineSet

	// owningMachineDeployment return the MachineDeployment controlling the MachineSet owning this machine.
	// Note: The value will be nil in case of stand-alone Machines or in case of stand-alone MachineSet.
	owningMachineDeployment *clusterv1.MachineDeployment

	// infraMachine is the Infrastructure Machine object that is referenced by the
	// Machine. It is set after reconcileInfrastructure is called.
	infraMachine contractapi.InfraMachine

	// infraMachineGVK is the GVK of InfraMachine
	infraMachineGVK schema.GroupVersionKind

	// infraMachineNotFound is true if getting the infra machine object failed with an NotFound err
	infraMachineIsNotFound bool

	// bootstrapConfig is the BootstrapConfig object that is referenced by the
	// Machine. It is set after reconcileBootstrap is called.
	bootstrapConfig contractapi.BootstrapConfig

	// bootstrapConfigGVK is the GVK of BootstrapConfig
	bootstrapConfigGVK schema.GroupVersionKind

	// bootstrapConfigNotFound is true if getting the BootstrapConfig object failed with an NotFound err
	bootstrapConfigIsNotFound bool

	// node is the Kubernetes node hosted on the machine.
	node *corev1.Node

	// nodeGetError is the error that occurred when trying to get the Node.
	nodeGetError error

	// deletingReason is the reason that should be used when setting the Deleting condition.
	deletingReason string

	// deletingMessage is the message that should be used when setting the Deleting condition.
	deletingMessage string

	// updatingReason is the reason that should be used when setting the Updating condition.
	updatingReason string

	// updatingMessage is the message that should be used when setting the Updating condition.
	updatingMessage string
}
```

{{< /details >}}

`scope` is a struct that contains the context of this Machine. It holds only what was read during this pass, and nothing is kept between passes.

### The steps in `alwaysReconcile`

#### `reconcileMachineOwnerAndLabels`

{{< details summary="`machine_controller.go` L452–471: reconcileMachineOwnerAndLabels" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L452-L471)

```go
func (r *Reconciler) reconcileMachineOwnerAndLabels(_ context.Context, s *scope) (ctrl.Result, error) {
	// If the machine is a stand-alone Machine, then set it as directly
	// owned by the Cluster (if not already present).
	if r.shouldAdopt(s.machine) {
		s.machine.SetOwnerReferences(util.EnsureOwnerRef(s.machine.GetOwnerReferences(), metav1.OwnerReference{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Cluster",
			Name:       s.cluster.Name,
			UID:        s.cluster.UID,
		}))
	}

	// Always add the cluster label.
	if s.machine.Labels == nil {
		s.machine.Labels = make(map[string]string)
	}
	s.machine.Labels[clusterv1.ClusterNameLabel] = s.machine.Spec.ClusterName

	return ctrl.Result{}, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L1116–1140: shouldAdopt" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L1116-L1140)

```go
func (r *Reconciler) shouldAdopt(m *clusterv1.Machine) bool {
	// if the machine is controlled by something (MS or KCP), or if it is a stand-alone machine directly owned by the Cluster, then no-op.
	if metav1.GetControllerOf(m) != nil || util.HasOwner(m.GetOwnerReferences(), clusterv1.GroupVersion.String(), []string{"Cluster"}) {
		return false
	}

	// Note: following checks are required because after restore from a backup both the Machine controller and the
	// MachineSet, MachinePool, or ControlPlane controller are racing to adopt Machines, see https://github.com/kubernetes-sigs/cluster-api/issues/7529

	// If the Machine is originated by a MachineSet, it should not be adopted directly by the Cluster as a stand-alone Machine.
	if _, ok := m.Labels[clusterv1.MachineSetNameLabel]; ok {
		return false
	}

	// If the Machine is originated by a MachinePool object, it should not be adopted directly by the Cluster as a stand-alone Machine.
	if _, ok := m.Labels[clusterv1.MachinePoolNameLabel]; ok {
		return false
	}

	// If the Machine is originated by a ControlPlane object, it should not be adopted directly by the Cluster as a stand-alone Machine.
	if _, ok := m.Labels[clusterv1.MachineControlPlaneNameLabel]; ok {
		return false
	}
	return true
}
```

{{< /details >}}

`reconcileMachineOwnerAndLabels` first checks where this Machine comes from. `shouldAdopt` returns true only when the Machine is a standalone object: nothing controls it, the Cluster doesn't own it yet, and it has no label saying a MachineSet, MachinePool or control plane created it. In that case, the Cluster should own the Machine. Setting this owner reference matters because, when the Cluster is deleted, the Cluster controller deletes only the objects it owns. A standalone Machine without the owner reference would never be deleted, and the Cluster's deletion would get stuck waiting for it. `reconcileMachineOwnerAndLabels` also sets the cluster-name label, and that label is how the Cluster controller finds the Machine during deletion.

Basically, cluster-name label decides whether the Cluster controller sees the Machine at all. If it does, the Machine is counted and the Cluster waits for it. Owner reference decides what controller should delete the Machine.

#### `reconcileBootstrap`

{{< details summary="`machine_controller_phases.go` L154–240: reconcileBootstrap" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_phases.go#L154-L240)

```go
func (r *Reconciler) reconcileBootstrap(ctx context.Context, s *scope) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	cluster := s.cluster
	m := s.machine

	// If the Bootstrap ref is nil (and so the machine should use user generated data secret), return.
	if !m.Spec.Bootstrap.ConfigRef.IsDefined() {
		return ctrl.Result{}, nil
	}

	// Call generic external reconciler if we have an external reference.
	objGVK, obj, err := r.reconcileExternal(ctx, cluster, m, m.Spec.Bootstrap.ConfigRef, setup.DynamicCacheBootstrapConfigObjectType)
	if err != nil {
		if apierrors.IsNotFound(err) {
			s.bootstrapConfigIsNotFound = true

			if !s.machine.DeletionTimestamp.IsZero() {
				// Tolerate bootstrap object not found when the machine is being deleted.
				// TODO: we can also relax this and tolerate the absence of the bootstrap ref way before, e.g. after node ref is set
				return ctrl.Result{}, nil
			}
			log.Info("Could not find bootstrap config object, requeuing", m.Spec.Bootstrap.ConfigRef.Kind, klog.KRef(m.Namespace, m.Spec.Bootstrap.ConfigRef.Name))
			// TODO: we can make this smarter and requeue only if we are before node ref is set
			return ctrl.Result{RequeueAfter: externalReadyWait}, nil
		}
		return ctrl.Result{}, err
	}
	// Note: This type cast is safe because obj will always be a contract BootstrapConfig.
	s.bootstrapConfig = obj.(contractapi.BootstrapConfig)
	s.bootstrapConfigGVK = objGVK

	// If the bootstrap data is populated, set ready and return.
	if m.Spec.Bootstrap.DataSecretName != nil {
		m.Status.Initialization.BootstrapDataSecretCreated = new(true)
		v1beta1conditions.MarkTrue(m, clusterv1.BootstrapReadyV1Beta1Condition)
		return ctrl.Result{}, nil
	}

	// Determine contract version used by the BootstrapConfig.
	contractVersion, err := contract.GetContractVersion(ctx, r.Client, s.bootstrapConfigGVK.GroupKind())
	if err != nil {
		return ctrl.Result{}, err
	}

	// Determine if the data secret was created.
	dataSecretCreated := s.bootstrapConfig.GetDataSecretCreated()

	// Report a summary of current status of the bootstrap object defined for this machine.
	fallBack := v1beta1conditions.WithFallbackValue(dataSecretCreated, clusterv1.WaitingForDataSecretFallbackV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
	if !s.machine.DeletionTimestamp.IsZero() {
		fallBack = v1beta1conditions.WithFallbackValue(dataSecretCreated, clusterv1.DeletingV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
	}
	v1beta1conditions.SetMirror(m, clusterv1.BootstrapReadyV1Beta1Condition, s.bootstrapConfig, fallBack)

	if !s.bootstrapConfig.GetDeletionTimestamp().IsZero() {
		return ctrl.Result{}, nil
	}

	// If the data secret was not created yet, return.
	if !dataSecretCreated {
		// Only log if the Machine is a control plane Machine or the Cluster is already initialized to reduce noise.
		if util.IsControlPlaneMachine(m) || conditions.IsTrue(s.cluster, clusterv1.ClusterControlPlaneInitializedCondition) {
			r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForBootstrapDataSecretKey(m),
				fmt.Sprintf("Waiting for bootstrap provider to generate data secret and set %s on %s",
					contract.Bootstrap().DataSecretCreated(contractVersion).Path().String(), s.bootstrapConfigGVK.Kind),
				s.bootstrapConfigGVK.Kind, klog.KObj(s.bootstrapConfig))
		}
		return ctrl.Result{}, nil
	}

	// Get and set the dataSecretName containing the bootstrap data.
	secretName := s.bootstrapConfig.GetDataSecretName()
	if secretName == "" {
		return ctrl.Result{}, pkgerrors.Errorf("got empty %s field from %s %s",
			contract.Bootstrap().DataSecretName().Path().String(),
			s.bootstrapConfigGVK.Kind, klog.KObj(s.bootstrapConfig))
	}

	m.Spec.Bootstrap.DataSecretName = new(secretName)

	if !ptr.Deref(m.Status.Initialization.BootstrapDataSecretCreated, false) {
		r.logRateLimiter.Forget(waitingForBootstrapDataSecretKey(m))
		log.Info("Bootstrap provider generated data secret", s.bootstrapConfigGVK.Kind, klog.KObj(s.bootstrapConfig), "Secret", klog.KRef(m.Namespace, secretName), "duration", time.Since(m.CreationTimestamp.Time).Truncate(time.Second/10))
	}
	m.Status.Initialization.BootstrapDataSecretCreated = new(true)
	return ctrl.Result{}, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller_phases.go` L89–151: ensureExternalOwnershipAndWatch" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_phases.go#L89-L151)

```go
func (r *Reconciler) ensureExternalOwnershipAndWatch(ctx context.Context, cluster *clusterv1.Cluster, m *clusterv1.Machine, ref clusterv1.ContractVersionedObjectReference, objectType dynamiccache.ObjectType) (schema.GroupVersionKind, client.Object, error) {
	key := client.ObjectKey{Namespace: m.Namespace, Name: ref.Name}
	objGVK, obj, err := r.DynamicCache.GetContractObject(ctx, objectType, ref.GroupKind(), key)
	if err != nil {
		return schema.GroupVersionKind{}, nil, err
	}

	// Ensure we add a watch to the external object, if there isn't one already.
	if err := r.DynamicCache.Watch(ctx, "machine-controller", r.controller, objectType, objGVK.GroupKind(), handler.EnqueueRequestForOwner(r.Client.Scheme(), r.Client.RESTMapper(), &clusterv1.Machine{})); err != nil {
		return schema.GroupVersionKind{}, nil, err
	}

	desiredOwnerRef := metav1.OwnerReference{
		APIVersion: clusterv1.GroupVersion.String(),
		Kind:       "Machine",
		Name:       m.Name,
		UID:        m.UID,
		Controller: new(true),
	}

	hasOnCreateOwnerRefs, err := hasOnCreateOwnerRefs(cluster, m, objGVK, obj)
	if err != nil {
		return schema.GroupVersionKind{}, nil, err
	}

	if !hasOnCreateOwnerRefs &&
		util.HasExactOwnerRef(obj.GetOwnerReferences(), desiredOwnerRef) &&
		obj.GetLabels()[clusterv1.ClusterNameLabel] == m.Spec.ClusterName {
		return objGVK, obj, nil
	}

	original := obj.DeepCopyObject().(client.Object)

	// removeOnCreateOwnerRefs removes MachineSet and control plane owners from the objects referred to by a Machine.
	// These owner references are added initially because Machines don't exist when those objects are created.
	// At this point the Machine exists and can be set as the controller reference.
	if err := removeOnCreateOwnerRefs(cluster, m, objGVK, obj); err != nil {
		return schema.GroupVersionKind{}, nil, err
	}

	// Set external object ControllerReference to the Machine.
	if err := controllerutil.SetControllerReference(m, obj, r.Client.Scheme()); err != nil {
		return schema.GroupVersionKind{}, nil, err
	}

	labels := obj.GetLabels()
	if labels == nil {
		labels = make(map[string]string)
	}
	labels[clusterv1.ClusterNameLabel] = m.Spec.ClusterName
	obj.SetLabels(labels)

	c, ok := r.DynamicCache.GetWriter(ctx, objGVK)
	if !ok {
		return schema.GroupVersionKind{}, nil, pkgerrors.Errorf("failed to create client for %s %s",
			objGVK.Kind, klog.KObj(obj))
	}

	if err := c.Patch(ctx, obj, client.MergeFrom(original)); err != nil {
		return schema.GroupVersionKind{}, nil, err
	}
	return objGVK, obj, nil
}
```

{{< /details >}}

`reconcileBootstrap` waits until the Machine has its bootstrap data: the Secret with the cloud-init (or Ignition) the VM boots with.

- If there is no `spec.bootstrap.configRef`, there is nothing to do. The user put the Secret's name in `spec.bootstrap.dataSecretName` themselves.
- Otherwise it reads the config object (a KubeadmConfig, for example) through `ensureExternalOwnershipAndWatch`. That function makes sure the Machine controller watches that kind, so a change to the config triggers a reconcile of its Machine. It also makes the Machine the config's controller owner. The MachineSet or the control plane that created the config owned it at first, because the Machine didn't exist yet, and those owner references are replaced here. And it sets the cluster-name label.
- If the config doesn't exist, it requeues after 30 seconds, unless the Machine is being deleted.
- If `spec.bootstrap.dataSecretName` is already set, the job is done: it sets `status.initialization.bootstrapDataSecretCreated`.
- Otherwise it waits for the provider to report that the data Secret was created. There is no requeue here; the watch brings the Machine back when the config changes. Once the Secret exists, it copies its name into `spec.bootstrap.dataSecretName`, which is the field the infrastructure provider reads.

#### `reconcileInfrastructure`

{{< details summary="`machine_controller_phases.go` L247–354: reconcileInfrastructure" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_phases.go#L247-L354)

```go
func (r *Reconciler) reconcileInfrastructure(ctx context.Context, s *scope) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	cluster := s.cluster
	m := s.machine

	// Call generic external reconciler.
	objGVK, obj, err := r.reconcileExternal(ctx, cluster, m, m.Spec.InfrastructureRef, setup.DynamicCacheInfraMachineObjectType)
	if err != nil {
		if apierrors.IsNotFound(err) {
			s.infraMachineIsNotFound = true

			if !s.machine.DeletionTimestamp.IsZero() {
				// Tolerate infra machine not found when the machine is being deleted.
				return ctrl.Result{}, nil
			}

			if ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
				// Infra object went missing after the machine was up and running
				log.Error(err, "Machine infrastructure reference has been deleted after provisioning was completed, setting failure state")
				if m.Status.Deprecated == nil {
					m.Status.Deprecated = &clusterv1.MachineDeprecatedStatus{}
				}
				if m.Status.Deprecated.V1Beta1 == nil {
					m.Status.Deprecated.V1Beta1 = &clusterv1.MachineV1Beta1DeprecatedStatus{}
				}
				m.Status.Deprecated.V1Beta1.FailureReason = ptr.To(capierrors.InvalidConfigurationMachineError)
				m.Status.Deprecated.V1Beta1.FailureMessage = new(fmt.Sprintf("Machine infrastructure resource %s %s has been deleted after provisioning was completed",
					m.Spec.InfrastructureRef.Kind, klog.KRef(m.Namespace, m.Spec.InfrastructureRef.Name)))
				return ctrl.Result{}, pkgerrors.Errorf("could not find %s %s for Machine %s", m.Spec.InfrastructureRef.Kind, klog.KRef(m.Namespace, m.Spec.InfrastructureRef.Name), klog.KObj(m))
			}
			log.Info("Could not find InfrastructureMachine, requeuing", m.Spec.InfrastructureRef.Kind, klog.KRef(m.Namespace, m.Spec.InfrastructureRef.Name))
			return ctrl.Result{RequeueAfter: externalReadyWait}, nil
		}
		return ctrl.Result{}, err
	}
	// Note: This type cast is safe because obj will always be a contract InfraMachine.
	s.infraMachine = obj.(contractapi.InfraMachine)
	s.infraMachineGVK = objGVK

	// Determine contract version used by the InfraMachine.
	contractVersion, err := contract.GetContractVersion(ctx, r.Client, s.infraMachineGVK.GroupKind())
	if err != nil {
		return ctrl.Result{}, err
	}

	// Determine if the InfrastructureMachine is provisioned.
	provisioned := s.infraMachine.GetProvisioned()
	if provisioned && !ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
		log.Info("Infrastructure provider has completed provisioning", s.infraMachineGVK.Kind, klog.KObj(s.infraMachine), "duration", time.Since(m.CreationTimestamp.Time).Truncate(time.Second/10))
	}

	// Report a summary of current status of the InfrastructureMachine for this Machine.
	fallBack := v1beta1conditions.WithFallbackValue(provisioned, clusterv1.WaitingForInfrastructureFallbackV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
	if !s.machine.DeletionTimestamp.IsZero() {
		fallBack = v1beta1conditions.WithFallbackValue(provisioned, clusterv1.DeletingV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
	}
	v1beta1conditions.SetMirror(m, clusterv1.InfrastructureReadyV1Beta1Condition, s.infraMachine, fallBack)

	if !s.infraMachine.GetDeletionTimestamp().IsZero() {
		return ctrl.Result{}, nil
	}

	// If the InfrastructureMachine is not provisioned (and it wasn't already provisioned before), return.
	if !provisioned && !ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
		// Only log if the Machine is a control plane Machine or the Cluster is already initialized to reduce noise.
		if util.IsControlPlaneMachine(m) || conditions.IsTrue(s.cluster, clusterv1.ClusterControlPlaneInitializedCondition) {
			r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForInfrastructureProvisionedKey(m),
				fmt.Sprintf("Waiting for infrastructure provider to set %s on %s",
					contract.InfrastructureMachine().Provisioned(contractVersion).Path().String(), s.infraMachineGVK.Kind),
				s.infraMachineGVK.Kind, klog.KObj(s.infraMachine))
		}
		return ctrl.Result{}, nil
	}

	// Get providerID from the InfrastructureMachine (intentionally not setting it on the Machine yet).
	providerID := s.infraMachine.GetProviderID()
	if providerID == "" {
		r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForInfrastructureProviderIDKey(m),
			fmt.Sprintf("Waiting for infrastructure provider to set %s on %s",
				contract.InfrastructureMachine().ProviderID().Path().String(), s.infraMachineGVK.Kind),
			s.infraMachineGVK.Kind, klog.KObj(s.infraMachine))
		// Slow down reconcile frequency, provisioning infrastructure takes some time.
		r.controller.DeferNextReconcileForObject(s.machine, time.Now().Add(5*time.Second))
		return ctrl.Result{}, nil // Note: Requeue is not needed, changes to InfraMachine trigger another reconcile.
	}

	// Get and set addresses from the InfrastructureMachine.
	m.Status.Addresses = s.infraMachine.GetAddresses()

	// Get deprecatedFailureDomain from the InfrastructureMachine.
	if s.infraMachine.GetSpecFailureDomain() != "" {
		m.Spec.FailureDomain = s.infraMachine.GetSpecFailureDomain()
	}

	// Get failureDomain from the InfrastructureMachine.
	m.Status.FailureDomain = s.infraMachine.GetFailureDomain()

	// When we hit this point providerID is set, and either:
	// - the infra machine is reporting provisioned for the first time
	// - the infra machine already reported provisioned (and thus m.Status.InfrastructureReady is already true and it should not flip back)
	m.Spec.ProviderID = providerID
	if !ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
		r.logRateLimiter.Forget(waitingForInfrastructureProvisionedKey(m))
		r.logRateLimiter.Forget(waitingForInfrastructureProviderIDKey(m))
	}
	m.Status.Initialization.InfrastructureProvisioned = new(true)
	return ctrl.Result{}, nil
}
```

{{< /details >}}

`reconcileInfrastructure` waits for the infrastructure provider to finish the VM, then copies its `providerID` and addresses onto the Machine.

If `infraMachine` is not found, it sets `s.infraMachineIsNotFound = true`, which the status code uses later, and then checks three cases. The first case is when the deletion timestamp is set. The Machine is being deleted anyway, so a missing ProxmoxMachine is expected, and we can skip this case. The second case is when `InfrastructureProvisioned` is `true`. In this case, we set the error message on the Machine and return. Otherwise, meaning it was never provisioned, we requeue after 30 s.

If the InfraMachine is found, we can check the status based on two fields.
1. `s.infraMachine.GetProvisioned()`: what the provider says now, read from the ProxmoxMachine on this pass.
2. `m.Status.Initialization.InfrastructureProvisioned`: what the Machine already recorded on an earlier pass.

| Provider says now (1) | Machine recorded before (2) | Meaning |
|---|---|---|
| false | false | still provisioning |
| true | false | this pass is the first time |
| true | true | Running Machine, every later pass |
| false | true | provider went back to "not provisioned" |

Next, we read `spec.providerID`. The VM might be provisioned, but the `providerID` might not be propagated by the provider (the provider must set `spec.providerID`). If the InfraMachine is provisioned but `providerID` is empty, we requeue it after 5 seconds.

Only if `providerID` is set by the infrastructure provider do we copy the provider ID, addresses, and failure domain from the InfraMachine to the CAPI Machine.

#### `reconcileNode`

{{< details summary="`machine_controller_noderef.go` L61–179: reconcileNode" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_noderef.go#L61-L179)

```go
func (r *Reconciler) reconcileNode(ctx context.Context, s *scope) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	cluster := s.cluster
	machine := s.machine
	infraMachine := s.infraMachine

	// Create a watch on the nodes in the Cluster.
	if err := r.watchClusterNodes(ctx, cluster); err != nil {
		s.nodeGetError = err
		return ctrl.Result{}, err
	}

	// Check that the Machine has a valid ProviderID.
	if machine.Spec.ProviderID == "" {
		v1beta1conditions.MarkFalse(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.WaitingForNodeRefV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
		return ctrl.Result{}, nil
	}

	remoteClient, err := r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
	if err != nil {
		s.nodeGetError = err
		return ctrl.Result{}, err
	}

	// Even if Status.NodeRef exists, continue to do the following checks to make sure Node is healthy
	node, err := r.getNode(ctx, remoteClient, machine.Spec.ProviderID)
	if err != nil {
		if pkgerrors.Is(err, ErrNodeNotFound) {
			if !s.machine.DeletionTimestamp.IsZero() {
				// Tolerate node not found when the machine is being deleted.
				return ctrl.Result{}, nil
			}
			// While a NodeRef is set in the status, failing to get that node means the node is deleted.
			// If Status.NodeRef is not set before, node still can be in the provisioning state.
			if machine.Status.NodeRef.IsDefined() {
				v1beta1conditions.MarkFalse(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.NodeNotFoundV1Beta1Reason, clusterv1.ConditionSeverityError, "")
				return ctrl.Result{}, pkgerrors.Wrapf(err, "no matching Node for Machine %q in namespace %q", machine.Name, machine.Namespace)
			}
			v1beta1conditions.MarkFalse(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.NodeProvisioningV1Beta1Reason, clusterv1.ConditionSeverityWarning, "Waiting for a node with matching ProviderID to exist")
			r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForNodeKey(machine), "Infrastructure provider reporting spec.providerID, matching Kubernetes Node is not yet available", machine.Spec.InfrastructureRef.Kind, klog.KRef(machine.Namespace, machine.Spec.InfrastructureRef.Name), "providerID", machine.Spec.ProviderID)
			// The Node watch is only set up once the control plane is initialized (see watchClusterNodes), and a
			// control plane made of stand-alone Machines is initialized only once one of them has a nodeRef. Until
			// then no event reconciles this Machine when its Node shows up or gets its providerID, so requeue
			// instead of waiting for the next resync.
			if !conditions.IsTrue(cluster, clusterv1.ClusterControlPlaneInitializedCondition) {
				return ctrl.Result{RequeueAfter: externalReadyWait}, nil
			}
			return ctrl.Result{}, nil
		}
		s.nodeGetError = err
		r.recorder.Event(machine, corev1.EventTypeWarning, "Failed to retrieve Node by ProviderID", err.Error())
		v1beta1conditions.MarkUnknown(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.NodeInspectionFailedV1Beta1Reason, "Failed to get the Node for this Machine by ProviderID")
		return ctrl.Result{}, err
	}
	s.node = node

	// Set the Machine NodeRef.
	if !machine.Status.NodeRef.IsDefined() {
		machine.Status.NodeRef = clusterv1.MachineNodeReference{
			Name: s.node.Name,
		}
		r.logRateLimiter.Forget(waitingForNodeKey(machine))
		log.Info("Infrastructure provider reporting spec.providerID, Kubernetes Node is now available", machine.Spec.InfrastructureRef.Kind, klog.KRef(machine.Namespace, machine.Spec.InfrastructureRef.Name), "providerID", machine.Spec.ProviderID, "Node", klog.KRef("", machine.Status.NodeRef.Name), "duration", time.Since(machine.CreationTimestamp.Time).Truncate(time.Second/10))
		r.recorder.Event(machine, corev1.EventTypeNormal, "SuccessfulSetNodeRef", machine.Status.NodeRef.Name)
	}

	// Set the NodeSystemInfo.
	machine.Status.NodeInfo = &s.node.Status.NodeInfo
	machine.Status.Version = s.node.Status.NodeInfo.KubeletVersion

	// Compute all the annotations that CAPI is setting on nodes;
	nodeAnnotations := annotations.GetManagedAnnotations(machine, r.AdditionalSyncMachineAnnotations...)

	// Compute labels to be propagated from Machines to nodes.
	// NOTE: CAPI should manage only a subset of node labels, everything else should be preserved.
	// NOTE: Once we reconcile node labels for the first time, the NodeUninitializedTaint is removed from the node.
	nodeLabels := labels.GetManagedLabels(machine.Labels, r.AdditionalSyncMachineLabels...)

	// Get interruptible instance status from the infrastructure provider and set the interruptible label on the node.
	interruptible := false
	if infraMachine != nil {
		// If interruptible is set and is true add the interruptible label to the node labels.
		if infraMachine.GetInterruptible() {
			nodeLabels[clusterv1.InterruptibleLabel] = ""
		}
	}

	_, nodeHadInterruptibleLabel := s.node.Labels[clusterv1.InterruptibleLabel]

	// Reconcile node taints
	if err := r.patchNode(ctx, remoteClient, s.node, nodeLabels, nodeAnnotations, machine, s.owningMachineSet, s.owningMachineDeployment); err != nil {
		return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to reconcile Node %s", klog.KObj(s.node))
	}
	if !nodeHadInterruptibleLabel && interruptible {
		// If the interruptible label is added to the node then record the event.
		// Nb. Only record the event if the node previously did not have the label to avoid recording
		// the event during every reconcile.
		r.recorder.Event(machine, corev1.EventTypeNormal, "SuccessfulSetInterruptibleNodeLabel", s.node.Name)
	}

	if s.infraMachine == nil || !s.infraMachine.GetDeletionTimestamp().IsZero() {
		v1beta1conditions.MarkFalse(s.machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.DeletingV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
		return ctrl.Result{}, nil
	}

	// Do the remaining node health checks, then set the node health to true if all checks pass.
	status, message := summarizeNodeV1beta1Conditions(s.node)
	if status == corev1.ConditionFalse {
		v1beta1conditions.MarkFalse(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.NodeConditionsFailedV1Beta1Reason, clusterv1.ConditionSeverityWarning, "%s", message)
		return ctrl.Result{}, nil
	}
	if status == corev1.ConditionUnknown {
		v1beta1conditions.MarkUnknown(machine, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.NodeConditionsFailedV1Beta1Reason, "%s", message)
		return ctrl.Result{}, nil
	}

	v1beta1conditions.MarkTrue(machine, clusterv1.MachineNodeHealthyV1Beta1Condition)
	return ctrl.Result{}, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L1142–1157: watchClusterNodes" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L1142-L1157)

```go
func (r *Reconciler) watchClusterNodes(ctx context.Context, cluster *clusterv1.Cluster) error {
	log := ctrl.LoggerFrom(ctx)

	if !conditions.IsTrue(cluster, clusterv1.ClusterControlPlaneInitializedCondition) {
		log.V(5).Info("Skipping node watching setup because control plane is not initialized")
		return nil
	}

	return r.ClusterCache.Watch(ctx, util.ObjectKey(cluster), clustercache.NewWatcher(clustercache.WatcherOptions{
		Name:         "machine-watchNodes",
		Watcher:      r.controller,
		Kind:         &corev1.Node{},
		EventHandler: handler.EnqueueRequestsFromMapFunc(r.nodeToMachine),
		Predicates:   []predicate.TypedPredicate[client.Object]{predicates.TypedResourceIsChanged[client.Object](r.Client.Scheme(), *r.predicateLog)},
	}))
}
```

{{< /details >}}

{{< details summary="`machine_controller_noderef.go` L227–254: getNode" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_noderef.go#L227-L254)

```go
func (r *Reconciler) getNode(ctx context.Context, c client.Reader, providerID string) (*corev1.Node, error) {
	nodeList := corev1.NodeList{}
	if err := c.List(ctx, &nodeList, client.MatchingFields{index.NodeProviderIDField: providerID}); err != nil {
		return nil, err
	}
	if len(nodeList.Items) == 0 {
		// If for whatever reason the index isn't registered or available, we fallback to loop over the whole list.
		nl := corev1.NodeList{}
		// Note: We don't use pagination as this is a cached client and a cached client doesn't support pagination.
		if err := c.List(ctx, &nl); err != nil {
			return nil, err
		}

		for _, node := range nl.Items {
			if providerID == node.Spec.ProviderID {
				return &node, nil
			}
		}

		return nil, ErrNodeNotFound
	}

	if len(nodeList.Items) != 1 {
		return nil, fmt.Errorf("unexpectedly found more than one Node matching the providerID %s", providerID)
	}

	return &nodeList.Items[0], nil
}
```

{{< /details >}}

{{< details summary="`machine_controller_noderef.go` L258–375: patchNode" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_noderef.go#L258-L375)

```go
func (r *Reconciler) patchNode(ctx context.Context, remoteClient client.Client, node *corev1.Node, newLabels, newAnnotations map[string]string, m *clusterv1.Machine, ms *clusterv1.MachineSet, md *clusterv1.MachineDeployment) error {
	newNode := node.DeepCopy()

	// Adds the annotations from the Machine.
	// NOTE: in order to handle deletion we are tracking the annotations set from the Machine in an annotation
	// at the next reconcile we are going to use this for deleting annotations previously set by the Machine, but
	// not present anymore. Annotations not set from machines should be always preserved.
	if newNode.Annotations == nil {
		newNode.Annotations = make(map[string]string)
	}
	hasAnnotationChanges := false
	annotationsFromPreviousReconcile := strings.Split(newNode.Annotations[clusterv1.AnnotationsFromMachineAnnotation], ",")
	if len(annotationsFromPreviousReconcile) == 1 && annotationsFromPreviousReconcile[0] == "" {
		annotationsFromPreviousReconcile = []string{}
	}
	// append well known names
	annotationsFromPreviousReconcile = append(annotationsFromPreviousReconcile, CommonNodeAnnotations...)

	annotationsFromCurrentReconcile := make([]string, 0, len(newAnnotations))
	for k, v := range newAnnotations {
		if cur, ok := newNode.Annotations[k]; !ok || cur != v {
			newNode.Annotations[k] = v
			hasAnnotationChanges = true
		}
		annotationsFromCurrentReconcile = append(annotationsFromCurrentReconcile, k)
	}

	// Make sure any annotations that were in the previous reconcile but aren't in the current set are removed.
	for _, k := range annotationsFromPreviousReconcile {
		// Don't include the annotation used to track other annotations
		if k == clusterv1.AnnotationsFromMachineAnnotation {
			continue
		}
		if _, ok := newAnnotations[k]; !ok {
			delete(newNode.Annotations, k)
			hasAnnotationChanges = true
		}
	}

	// Adds the labels from the Machine.
	// NOTE: in order to handle deletion we are tracking the labels set from the Machine in an annotation.
	// At the next reconcile we are going to use this for deleting labels previously set by the Machine, but
	// not present anymore. Labels not set from machines should be always preserved.
	if newNode.Labels == nil {
		newNode.Labels = make(map[string]string)
	}
	hasLabelChanges := false
	labelsFromPreviousReconcile := strings.Split(newNode.Annotations[clusterv1.LabelsFromMachineAnnotation], ",")
	if len(labelsFromPreviousReconcile) == 1 && labelsFromPreviousReconcile[0] == "" {
		labelsFromPreviousReconcile = []string{}
	}
	labelsFromCurrentReconcile := make([]string, 0, len(newLabels))
	for k, v := range newLabels {
		if cur, ok := newNode.Labels[k]; !ok || cur != v {
			newNode.Labels[k] = v
			hasLabelChanges = true
		}
		labelsFromCurrentReconcile = append(labelsFromCurrentReconcile, k)
	}
	for _, k := range labelsFromPreviousReconcile {
		if _, ok := newLabels[k]; !ok {
			delete(newNode.Labels, k)
			hasLabelChanges = true
		}
	}

	// drop the well known annotations before setting the value of AnnotationsFromMachineAnnotation so we're not double-accounting
	// our own metadata
	finalAnnotationsFromCurrentReconcile := []string{}
	for _, entry := range annotationsFromCurrentReconcile {
		if slices.Contains(CommonNodeAnnotations, entry) {
			continue
		}
		finalAnnotationsFromCurrentReconcile = append(finalAnnotationsFromCurrentReconcile, entry)
	}

	// Sort entries so that comparisons in tests are determinate
	slices.Sort(finalAnnotationsFromCurrentReconcile)
	slices.Sort(labelsFromCurrentReconcile)

	finalAnnotationsFromMachine := strings.Join(finalAnnotationsFromCurrentReconcile, ",")
	newLabelsFromMachine := strings.Join(labelsFromCurrentReconcile, ",")

	annotations.AddAnnotations(newNode, map[string]string{clusterv1.LabelsFromMachineAnnotation: newLabelsFromMachine})
	annotations.AddAnnotations(newNode, map[string]string{clusterv1.AnnotationsFromMachineAnnotation: finalAnnotationsFromMachine})

	// Drop the NodeUninitializedTaint taint on the node given that we are reconciling labels.
	hasTaintChanges := taints.RemoveNodeTaint(newNode, clusterv1.NodeUninitializedTaint)

	// Propagate taints set on the Machine to the Node.
	var propagateTaintsChanges bool
	if features.Gates.Enabled(features.MachineTaintPropagation) {
		var err error
		if propagateTaintsChanges, err = propagateMachineTaintsToNode(newNode, m.Spec.Taints); err != nil {
			return pkgerrors.Wrapf(err, "failed to propagate Machine taints to Node %s", klog.KObj(node))
		}
	}

	// Set Taint to a node in an old MachineSet and unset Taint from a node in a new MachineSet
	isOutdated, err := shouldNodeHaveOutdatedTaint(ms, md)
	if err != nil {
		return pkgerrors.Wrapf(err, "failed to check if Node %s is outdated", klog.KRef("", node.Name))
	}
	if isOutdated {
		hasTaintChanges = taints.EnsureNodeTaint(newNode, clusterv1.NodeOutdatedRevisionTaint) || hasTaintChanges
	} else {
		hasTaintChanges = taints.RemoveNodeTaint(newNode, clusterv1.NodeOutdatedRevisionTaint) || hasTaintChanges
	}

	if !hasAnnotationChanges && !hasLabelChanges && !hasTaintChanges && !propagateTaintsChanges {
		return nil
	}

	// Use optimistic locking to avoid conflicts with other controllers.
	mergeOptions := []client.MergeFromOption{client.MergeFromWithOptimisticLock{}}

	return remoteClient.Patch(ctx, newNode, client.StrategicMergeFrom(node, mergeOptions...))
}
```

{{< /details >}}

`reconcileNode` looks up the Node in the tenant cluster by the Machine's `spec.providerID`. The first time it finds one, it records the Node's name in `status.nodeRef`. That field is set once and never cleared, so it works as the Machine's memory: "I have seen my Node before."

This matters when the lookup comes back empty. The Node is missing in both of these cases, but they mean very different things:

| Node found now | `status.nodeRef` set | Meaning |
|---|---|---|
| no | no | The VM is still booting or kubelet hasn't joined yet. Wait. |
| no | yes | The Node existed and is gone. Report an error. |
| yes | no | First time: set `status.nodeRef`. |
| yes | yes | Normal pass. |

It's the same trick as `InfrastructureProvisioned` in the previous section: a flag that only ever goes from false to true lets the controller tell "not there yet" apart from "was there, now deleted".

How does a Node disappear while its Machine is still alive? The easiest way is someone running `kubectl delete node` against the tenant. In my setup there's a less obvious one: the tenant's etcd runs on the management cluster as a Kamaji datastore, so restoring it to a point before the worker joined would remove the Node object while the Machine, which lives in a different etcd, still has its `nodeRef`.

When that happens, the Machine reports `NodeHealthy` as False with reason `NodeDeleted` ("Node … has been deleted while the Machine still exists"), and the reconcile returns an error so it keeps retrying. It doesn't recreate the Node or clear `nodeRef`, and the phase stays `Running`, because the phase only checks that `nodeRef` is set and the infrastructure is provisioned. Replacing the Machine is MachineHealthCheck's job. I don't run one, so in my lab that Machine would just sit there until I deleted it.

#### `reconcileCertificateExpiry`

{{< details summary="`machine_controller_phases.go` L364–408: reconcileCertificateExpiry" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_phases.go#L364-L408)

```go
func (r *Reconciler) reconcileCertificateExpiry(_ context.Context, s *scope) (ctrl.Result, error) {
	m := s.machine
	var annotations map[string]string

	if !util.IsControlPlaneMachine(m) {
		// If the machine is not a control plane machine, return early.
		return ctrl.Result{}, nil
	}

	var expiryInfoFound bool

	// Check for certificate expiry information in the machine annotation.
	// This should take precedence over other information.
	annotations = m.GetAnnotations()
	if expiry, ok := annotations[clusterv1.MachineCertificatesExpiryDateAnnotation]; ok {
		expiryInfoFound = true
		expiryTime, err := time.Parse(time.RFC3339, expiry)
		if err != nil {
			return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to reconcile certificates expiry: failed to parse expiry date from annotation on %s", klog.KObj(m))
		}
		expTime := metav1.NewTime(expiryTime)
		m.Status.CertificatesExpiryDate = expTime
	} else if s.bootstrapConfig != nil {
		// If the expiry information is not available on the machine annotation
		// look for it on the bootstrap config.
		annotations = s.bootstrapConfig.GetAnnotations()
		if expiry, ok := annotations[clusterv1.MachineCertificatesExpiryDateAnnotation]; ok {
			expiryInfoFound = true
			expiryTime, err := time.Parse(time.RFC3339, expiry)
			if err != nil {
				return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to reconcile certificates expiry: failed to parse expiry date from annotation on %s", klog.KObj(s.bootstrapConfig))
			}
			expTime := metav1.NewTime(expiryTime)
			m.Status.CertificatesExpiryDate = expTime
		}
	}

	// If the certificates expiry information is not fond on the machine
	// and on the bootstrap config then reset machine.status.certificatesExpiryDate.
	if !expiryInfoFound {
		m.Status.CertificatesExpiryDate = metav1.Time{}
	}

	return ctrl.Result{}, nil
}
```

{{< /details >}}

This only applies to control plane Machines. It reads the `machine.cluster.x-k8s.io/certificates-expiry` annotation, first from the Machine and then from the bootstrap config, and copies the date to `status.certificatesExpiryDate`. If neither has it, the field is cleared.

The Machine controller only copies the date. With kubeadm, KCP reads the API server certificate's expiry from the Node and writes the annotation on the KubeadmConfig. KCP is also what uses the date: with `spec.rollout.before.certificatesExpiryDays`, it rolls out Machines whose certificates expire within that many days.

## After the steps: the deferred function

{{< details summary="`machine_controller.go` L246–259: deferred status update and patch" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L246-L259)

```go
	defer func() {
		updateRes := r.updateStatus(ctx, s)
		retres = util.LowestNonZeroResult(retres, updateRes)

		// Always attempt to patch the object and status after each reconciliation.
		// Patch ObservedGeneration only if the reconciliation completed successfully
		patchOpts := []patch.Option{}
		if reterr == nil {
			patchOpts = append(patchOpts, patch.WithStatusObservedGeneration{})
		}
		if err := patchMachine(ctx, patchHelper, m, patchOpts...); err != nil {
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()
```

{{< /details >}}

{{< details summary="`machine_controller_status.go` L46–75: updateStatus" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_status.go#L46-L75)

```go
func (r *Reconciler) updateStatus(ctx context.Context, s *scope) ctrl.Result {
	// Update status from the Bootstrap Config external resource.
	// Note: some of the status fields derived from the Bootstrap Config are managed in reconcileBootstrap, e.g. status.BootstrapReady, etc.
	// here we are taking care only of the delta (condition).
	setBootstrapReadyCondition(ctx, s.machine, s.bootstrapConfig, s.bootstrapConfigIsNotFound)

	// Update status from the InfraMachine external resource.
	// Note: some of the status fields derived from the InfraMachine are managed in reconcileInfrastructure, e.g. status.InfrastructureReady, etc.
	// here we are taking care only of the delta (condition).
	setInfrastructureReadyCondition(ctx, s.machine, s.infraMachine, s.infraMachineIsNotFound)

	// Update status from the Node external resource.
	// Note: some of the status fields are managed in reconcileNode, e.g. status.NodeRef, etc.
	// here we are taking care only of the delta (condition).
	healthCheckingState := r.ClusterCache.GetHealthCheckingState(ctx, client.ObjectKeyFromObject(s.cluster))
	setNodeHealthyAndReadyConditions(ctx, s.cluster, s.machine, s.node, s.nodeGetError, healthCheckingState, r.RemoteConditionsGracePeriod)

	// Updates Machine status not observed from Bootstrap Config, InfraMachine or Node (update Machine's own status).
	// Note: some of the status are set in reconcileCertificateExpiry (e.g.status.CertificatesExpiryDate),
	// in reconcileDelete (e.g. status.Deletion nested fields), and also in the defer patch at the end of the main reconcile loop (status.ObservedGeneration) etc.
	// Note: also other controllers adds conditions to the machine object (machine's owner controller sets the UpToDate condition,
	// MHC controller sets HealthCheckSucceeded and OwnerRemediated conditions, KCP sets conditions about etcd and control plane pods).
	setDeletingCondition(ctx, s.machine, s.deletingReason, s.deletingMessage)
	setUpdatingCondition(ctx, s.machine, s.updatingReason, s.updatingMessage)
	setUpToDateCondition(ctx, s.machine, s.owningMachineSet, s.owningMachineDeployment)
	setReadyCondition(ctx, s.machine)
	setMachinePhaseAndLastUpdated(ctx, s.machine)

	return setAvailableCondition(ctx, s.machine)
}
```

{{< /details >}}

{{< details summary="`machine_controller_status.go` L918–954: setMachinePhaseAndLastUpdated" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller_status.go#L918-L954)

```go
func setMachinePhaseAndLastUpdated(_ context.Context, m *clusterv1.Machine) {
	originalPhase := m.Status.Phase

	// Set the phase to "pending" if nil.
	if m.Status.Phase == "" {
		m.Status.SetTypedPhase(clusterv1.MachinePhasePending)
	}

	// Set the phase to "provisioning" if bootstrap is ready and the infrastructure isn't.
	if ptr.Deref(m.Status.Initialization.BootstrapDataSecretCreated, false) && !ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
		m.Status.SetTypedPhase(clusterv1.MachinePhaseProvisioning)
	}

	// Set the phase to "provisioned" if there is a provider ID.
	if m.Spec.ProviderID != "" {
		m.Status.SetTypedPhase(clusterv1.MachinePhaseProvisioned)
	}

	// Set the phase to "running" if there is a NodeRef field and infrastructure is ready.
	if m.Status.NodeRef.IsDefined() && ptr.Deref(m.Status.Initialization.InfrastructureProvisioned, false) {
		m.Status.SetTypedPhase(clusterv1.MachinePhaseRunning)
	}

	if conditions.IsTrue(m, clusterv1.MachineUpdatingCondition) {
		m.Status.SetTypedPhase(clusterv1.MachinePhaseUpdating)
	}

	// Set the phase to "deleting" if the deletion timestamp is set.
	if !m.DeletionTimestamp.IsZero() {
		m.Status.SetTypedPhase(clusterv1.MachinePhaseDeleting)
	}

	// If the phase has changed, update the LastUpdated timestamp
	if m.Status.Phase != originalPhase {
		m.Status.LastUpdated = metav1.Now()
	}
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L323–368: patchMachine" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L323-L368)

```go
func patchMachine(ctx context.Context, patchHelper *patch.Helper, machine *clusterv1.Machine, options ...patch.Option) error {
	// Always update the readyCondition by summarizing the state of other conditions.
	// A step counter is added to represent progress during the provisioning process (instead we are hiding it
	// after provisioning - e.g. when a MHC condition exists - or during the deletion process).
	v1beta1conditions.SetSummary(machine,
		v1beta1conditions.WithConditions(
			// Infrastructure problems should take precedence over all the other conditions
			clusterv1.InfrastructureReadyV1Beta1Condition,
			// Bootstrap comes after, but it is relevant only during initial machine provisioning.
			clusterv1.BootstrapReadyV1Beta1Condition,
			// MHC reported condition should take precedence over the remediation progress
			clusterv1.MachineHealthCheckSucceededV1Beta1Condition,
			clusterv1.MachineOwnerRemediatedV1Beta1Condition,
			clusterv1.DrainingSucceededV1Beta1Condition,
		),
		v1beta1conditions.WithStepCounterIf(machine.DeletionTimestamp.IsZero() && machine.Spec.ProviderID == ""),
		v1beta1conditions.WithStepCounterIfOnly(
			clusterv1.BootstrapReadyV1Beta1Condition,
			clusterv1.InfrastructureReadyV1Beta1Condition,
		),
	)

	// Patch the object, ignoring conflicts on the conditions owned by this controller.
	// Also, if requested, we are adding additional options like e.g. Patch ObservedGeneration when issuing the
	// patch at the end of the reconcile loop.
	options = append(options,
		patch.WithOwnedV1Beta1Conditions{Conditions: []clusterv1.ConditionType{
			clusterv1.ReadyV1Beta1Condition,
			clusterv1.BootstrapReadyV1Beta1Condition,
			clusterv1.InfrastructureReadyV1Beta1Condition,
			clusterv1.DrainingSucceededV1Beta1Condition,
		}},
		patch.WithOwnedConditions{Conditions: []string{
			clusterv1.PausedCondition,
			clusterv1.MachineAvailableCondition,
			clusterv1.MachineReadyCondition,
			clusterv1.MachineBootstrapConfigReadyCondition,
			clusterv1.MachineInfrastructureReadyCondition,
			clusterv1.MachineNodeReadyCondition,
			clusterv1.MachineNodeHealthyCondition,
			clusterv1.MachineDeletingCondition,
			clusterv1.MachineUpdatingCondition,
		}},
	)

	return patchHelper.Patch(ctx, machine, options...)
```

{{< /details >}}

The deferred function runs after the steps, every time, even when a step returned an error. It does two things.

First, `updateStatus` turns what the steps found into conditions. The steps record facts, like `status.nodeRef` and `status.initialization`, and `updateStatus` derives the conditions from them and from the objects read into `scope`: `BootstrapConfigReady`, `InfrastructureReady`, `NodeReady` and `NodeHealthy`, then the Machine's own `Deleting`, `Updating`, `UpToDate`, `Ready` and `Available`, and finally the phase. `setAvailableCondition` can also ask for a requeue, so the Machine is checked again once `minReadySeconds` has passed.

The phase is worked out again on every pass, and a later row wins over an earlier one:

| Phase | When |
|---|---|
| Pending | the phase is empty (a new Machine) |
| Provisioning | the bootstrap data exists but the infrastructure isn't provisioned |
| Provisioned | `spec.providerID` is set |
| Running | `status.nodeRef` is set and the infrastructure is provisioned |
| Updating | the `Updating` condition is True (an in-place update) |
| Deleting | the deletion timestamp is set |

If no row matches, the phase stays what it was. And nothing in the table looks at the Node itself, which is why a Machine whose Node was deleted still says `Running`.

Then `patchMachine` writes everything in one patch. It tells the patch helper which conditions this controller owns, so on a conflict its values win for those. Conditions written by other controllers, like MHC's `HealthCheckSucceeded` or KCP's etcd conditions, aren't forced. `status.observedGeneration` is only updated when the reconcile succeeded, so an `observedGeneration` behind `metadata.generation` means the last reconcile of the current spec failed.

## Deleting a Machine

{{< details summary="`machine_controller.go` L473–689: reconcileDelete" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L473-L689)

```go
func (r *Reconciler) reconcileDelete(ctx context.Context, s *scope) (ctrl.Result, error) { //nolint:gocyclo
	log := ctrl.LoggerFrom(ctx)
	cluster := s.cluster
	m := s.machine

	// Set "fallback" reason and message. This is used if we don't set a more specific reason and message below.
	s.deletingReason = clusterv1.MachineDeletingReason
	s.deletingMessage = "Deletion started"

	err := r.isDeleteNodeAllowed(ctx, cluster, m, s.infraMachine)
	isDeleteNodeAllowed := err == nil
	if err != nil {
		switch err {
		case errNoControlPlaneNodes, errLastControlPlaneNode, errNilNodeRef, errClusterIsBeingDeleted, errControlPlaneIsBeingDeleted:
		default:
			s.deletingReason = clusterv1.MachineDeletingInternalErrorReason
			s.deletingMessage = "Please check controller logs for errors" //nolint:goconst // Not making this a constant for now
			return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to check if Kubernetes Node deletion is allowed")
		}
	}

	if isDeleteNodeAllowed {
		// pre-drain.delete lifecycle hook
		// Return early without error, will requeue if/when the hook owner removes the annotation.
		if annotations.HasWithPrefix(clusterv1.PreDrainDeleteHookAnnotationPrefix, m.Annotations) {
			var hooks []string
			for key := range m.Annotations {
				if strings.HasPrefix(key, clusterv1.PreDrainDeleteHookAnnotationPrefix) {
					hooks = append(hooks, key)
				}
			}
			slices.Sort(hooks)
			log.Info("Waiting for pre-drain hooks to succeed", "hooks", strings.Join(hooks, ","))
			if m.Status.Deletion == nil {
				m.Status.Deletion = &clusterv1.MachineDeletionStatus{}
			}
			if m.Status.Deletion.WaitForPreDrainHookStartTime.IsZero() {
				m.Status.Deletion.WaitForPreDrainHookStartTime = metav1.Now()
			}
			v1beta1conditions.MarkFalse(m, clusterv1.PreDrainDeleteHookSucceededV1Beta1Condition, clusterv1.WaitingExternalHookV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
			s.deletingReason = clusterv1.MachineDeletingWaitingForPreDrainHookReason
			s.deletingMessage = fmt.Sprintf("Waiting for pre-drain hooks to succeed (hooks: %s)", strings.Join(hooks, ","))
			return ctrl.Result{}, nil
		}
		v1beta1conditions.MarkTrue(m, clusterv1.PreDrainDeleteHookSucceededV1Beta1Condition)

		// Drain node before deletion and issue a patch in order to make this operation visible to the users.
		// In case the preTerminateHook is started or the infra machine is not found the Node drain is skipped.
		if r.isNodeDrainAllowed(m, s.infraMachine) {
			patchHelper, err := patch.NewHelper(m, r.Client)
			if err != nil {
				s.deletingReason = clusterv1.MachineDeletingInternalErrorReason
				s.deletingMessage = "Please check controller logs for errors"
				return ctrl.Result{}, err
			}

			if m.Status.Deletion == nil {
				m.Status.Deletion = &clusterv1.MachineDeletionStatus{}
			}
			if m.Status.Deletion.NodeDrainStartTime.IsZero() {
				log.Info("Draining Node")
				m.Status.Deletion.NodeDrainStartTime = metav1.Now()
			}

			// The DrainingSucceededCondition never exists before the node is drained for the first time.
			if v1beta1conditions.Get(m, clusterv1.DrainingSucceededV1Beta1Condition) == nil {
				v1beta1conditions.MarkFalse(m, clusterv1.DrainingSucceededV1Beta1Condition, clusterv1.DrainingV1Beta1Reason, clusterv1.ConditionSeverityInfo, "Draining the node before deletion")
			}
			s.deletingReason = clusterv1.MachineDeletingDrainingNodeReason
			s.deletingMessage = fmt.Sprintf("Drain not completed yet (started at %s):", m.Status.Deletion.NodeDrainStartTime.Format(time.RFC3339))

			if err := patchMachine(ctx, patchHelper, m); err != nil {
				s.deletingReason = clusterv1.MachineDeletingInternalErrorReason
				s.deletingMessage = "Please check controller logs for errors"
				return ctrl.Result{}, err
			}

			result, err := r.drainNode(ctx, s)
			if err != nil {
				v1beta1conditions.MarkFalse(m, clusterv1.DrainingSucceededV1Beta1Condition, clusterv1.DrainingFailedV1Beta1Reason, clusterv1.ConditionSeverityWarning, "%s", err.Error())
				s.deletingReason = clusterv1.MachineDeletingDrainingNodeReason
				s.deletingMessage = "Error draining Node, please check controller logs for errors"
				r.recorder.Eventf(m, corev1.EventTypeWarning, "FailedDrainNode", "error draining Machine's node %q: %v", m.Status.NodeRef.Name, err)
				return ctrl.Result{}, err
			}
			if !result.IsZero() {
				// Note: For non-error cases where the drain is not completed yet the DrainingSucceeded condition is updated in drainNode.
				return result, nil
			}

			v1beta1conditions.MarkTrue(m, clusterv1.DrainingSucceededV1Beta1Condition)
			r.recorder.Eventf(m, corev1.EventTypeNormal, "SuccessfulDrainNode", "success draining Machine's node %q", m.Status.NodeRef.Name)
		}

		// After node draining is completed, and if isNodeVolumeDetachingAllowed returns True, make sure all
		// volumes are detached before proceeding to delete the Node.
		// In case the node is unreachable, preTerminateHook is started or the infra machine is not found the wait for volume detachment is skipped.
		if r.isNodeVolumeDetachingAllowed(m, s.infraMachine) {
			if m.Status.Deletion == nil {
				m.Status.Deletion = &clusterv1.MachineDeletionStatus{}
			}
			if m.Status.Deletion.WaitForNodeVolumeDetachStartTime.IsZero() {
				m.Status.Deletion.WaitForNodeVolumeDetachStartTime = metav1.Now()
			}

			// The VolumeDetachSucceededCondition never exists before we wait for volume detachment for the first time.
			if v1beta1conditions.Get(m, clusterv1.VolumeDetachSucceededV1Beta1Condition) == nil {
				v1beta1conditions.MarkFalse(m, clusterv1.VolumeDetachSucceededV1Beta1Condition, clusterv1.WaitingForVolumeDetachV1Beta1Reason, clusterv1.ConditionSeverityInfo, "Waiting for node volumes to be detached")
			}
			s.deletingReason = clusterv1.MachineDeletingWaitingForVolumeDetachReason
			s.deletingMessage = fmt.Sprintf("Waiting for Node volumes to be detached (started at %s)", m.Status.Deletion.WaitForNodeVolumeDetachStartTime.Format(time.RFC3339))

			result, err := r.shouldWaitForNodeVolumes(ctx, s)
			if err != nil {
				s.deletingReason = clusterv1.MachineDeletingWaitingForVolumeDetachReason
				s.deletingMessage = "Error waiting for volumes to be detached from Node, please check controller logs for errors"
				r.recorder.Eventf(m, corev1.EventTypeWarning, "FailedWaitForVolumeDetach", "error waiting for node volumes detaching, Machine's node %q: %v", m.Status.NodeRef.Name, err)
				return ctrl.Result{}, err
			}
			if !result.IsZero() {
				return result, nil
			}
			v1beta1conditions.MarkTrue(m, clusterv1.VolumeDetachSucceededV1Beta1Condition)
			r.recorder.Eventf(m, corev1.EventTypeNormal, "NodeVolumesDetached", "success waiting for node volumes detaching Machine's node %q", m.Status.NodeRef.Name)
		}
	}

	// pre-term.delete lifecycle hook
	// Return early without error, will requeue if/when the hook owner removes the annotation.
	if annotations.HasWithPrefix(clusterv1.PreTerminateDeleteHookAnnotationPrefix, m.Annotations) {
		var hooks []string
		for key := range m.Annotations {
			if strings.HasPrefix(key, clusterv1.PreTerminateDeleteHookAnnotationPrefix) {
				hooks = append(hooks, key)
			}
		}
		slices.Sort(hooks)
		log.Info("Waiting for pre-terminate hooks to succeed", "hooks", strings.Join(hooks, ","))
		if m.Status.Deletion == nil {
			m.Status.Deletion = &clusterv1.MachineDeletionStatus{}
		}
		if m.Status.Deletion.WaitForPreTerminateHookStartTime.IsZero() {
			m.Status.Deletion.WaitForPreTerminateHookStartTime = metav1.Now()
		}
		v1beta1conditions.MarkFalse(m, clusterv1.PreTerminateDeleteHookSucceededV1Beta1Condition, clusterv1.WaitingExternalHookV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
		s.deletingReason = clusterv1.MachineDeletingWaitingForPreTerminateHookReason
		s.deletingMessage = fmt.Sprintf("Waiting for pre-terminate hooks to succeed (hooks: %s)", strings.Join(hooks, ","))
		return ctrl.Result{}, nil
	}
	v1beta1conditions.MarkTrue(m, clusterv1.PreTerminateDeleteHookSucceededV1Beta1Condition)

	infrastructureDeleted, err := r.reconcileDeleteInfrastructure(ctx, s)
	if err != nil {
		s.deletingReason = clusterv1.MachineDeletingInternalErrorReason
		s.deletingMessage = fmt.Sprintf("Failed to delete %s, please check controller logs for errors", m.Spec.InfrastructureRef.Kind)
		return ctrl.Result{}, err
	}
	if !infrastructureDeleted {
		r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForInfrastructureDeletionKey(m), "Waiting for infrastructure to be deleted", m.Spec.InfrastructureRef.Kind, klog.KRef(m.Namespace, m.Spec.InfrastructureRef.Name))
		s.deletingReason = clusterv1.MachineDeletingWaitingForInfrastructureDeletionReason
		s.deletingMessage = fmt.Sprintf("Waiting for %s to be deleted", m.Spec.InfrastructureRef.Kind)
		return ctrl.Result{}, nil
	}
	r.logRateLimiter.Forget(waitingForInfrastructureDeletionKey(m))

	if m.Spec.Bootstrap.ConfigRef.IsDefined() {
		bootstrapDeleted, err := r.reconcileDeleteBootstrap(ctx, s)
		if err != nil {
			s.deletingReason = clusterv1.MachineDeletingInternalErrorReason
			s.deletingMessage = fmt.Sprintf("Failed to delete %s, please check controller logs for errors", m.Spec.Bootstrap.ConfigRef.Kind)
			return ctrl.Result{}, err
		}
		if !bootstrapDeleted {
			r.logRateLimiter.InfoAtMostEvery(log, logRateLimitInterval, waitingForBootstrapDeletionKey(m), "Waiting for bootstrap to be deleted", m.Spec.Bootstrap.ConfigRef.Kind, klog.KRef(m.Namespace, m.Spec.Bootstrap.ConfigRef.Name))
			s.deletingReason = clusterv1.MachineDeletingWaitingForBootstrapDeletionReason
			s.deletingMessage = fmt.Sprintf("Waiting for %s to be deleted", m.Spec.Bootstrap.ConfigRef.Kind)
			return ctrl.Result{}, nil
		}
		r.logRateLimiter.Forget(waitingForBootstrapDeletionKey(m))
	}

	// We only delete the node after the underlying infrastructure is gone.
	// https://github.com/kubernetes-sigs/cluster-api/issues/2565
	if isDeleteNodeAllowed {
		log.Info(fmt.Sprintf("Deleting Node %s", m.Status.NodeRef.Name), "Node", klog.KRef("", m.Status.NodeRef.Name))

		if m.Status.Deletion == nil {
			m.Status.Deletion = &clusterv1.MachineDeletionStatus{}
		}
		if m.Status.Deletion.NodeDeletionStartTime.IsZero() {
			m.Status.Deletion.NodeDeletionStartTime = metav1.Now()
		}

		if err := r.deleteNode(ctx, cluster, m.Status.NodeRef.Name); err != nil && !apierrors.IsNotFound(pkgerrors.Cause(err)) {
			v1beta1conditions.MarkFalse(m, clusterv1.MachineNodeHealthyV1Beta1Condition, clusterv1.DeletionFailedV1Beta1Reason, clusterv1.ConditionSeverityWarning, "")
			r.recorder.Eventf(m, corev1.EventTypeWarning, "FailedDeleteNode", "error deleting Machine's Node: %v", err)

			// If the node deletion timeout is not expired yet, requeue the Machine for reconciliation.
			if !r.nodeDeletionTimeoutExceeded(m) {
				s.deletingReason = clusterv1.MachineDeletingDeletingNodeReason
				s.deletingMessage = "Error deleting Node, please check controller logs for errors"
				return ctrl.Result{}, err
			}
			log.Error(err, "Node deletion timeout expired, continuing without Node deletion", "Node", klog.KRef("", m.Status.NodeRef.Name))
		}
	}

	s.deletingReason = clusterv1.MachineDeletingDeletionCompletedReason
	s.deletingMessage = "Deletion completed"

	// Note: The Machine is gone once the patch removing the finalizer succeeds; if the patch fails the next reconcile logs this line again.
	if controllerutil.ContainsFinalizer(m, clusterv1.MachineFinalizer) {
		log.Info(fmt.Sprintf("Machine %s deleted", m.Name), "duration", time.Since(m.DeletionTimestamp.Time).Truncate(time.Second/10))
	}
	controllerutil.RemoveFinalizer(m, clusterv1.MachineFinalizer)
	return ctrl.Result{}, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L797–885: isDeleteNodeAllowed" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L797-L885)

```go
func (r *Reconciler) isDeleteNodeAllowed(ctx context.Context, cluster *clusterv1.Cluster, machine *clusterv1.Machine, infraMachine contractapi.InfraMachine) error {
	log := ctrl.LoggerFrom(ctx)
	// Return early if the cluster is being deleted.
	if !cluster.DeletionTimestamp.IsZero() {
		return errClusterIsBeingDeleted
	}

	var providerID string
	if machine.Spec.ProviderID != "" {
		providerID = machine.Spec.ProviderID
	} else if infraMachine != nil {
		// Fallback to retrieve from infraMachine.
		providerID = infraMachine.GetProviderID()
	}

	if !machine.Status.NodeRef.IsDefined() && providerID != "" {
		// If we don't have a node reference, but a provider id has been set,
		// try to retrieve the node one more time.
		//
		// NOTE: The following is a best-effort attempt to retrieve the node,
		// errors are logged but not returned to ensure machines are deleted
		// even if the node cannot be retrieved.
		remoteClient, err := r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
		if err != nil {
			log.Error(err, "Failed to get cluster client while deleting Machine and checking for nodes")
		} else {
			node, err := r.getNode(ctx, remoteClient, providerID)
			if err != nil && err != ErrNodeNotFound {
				log.Error(err, "Failed to get node while deleting Machine")
			} else if err == nil {
				machine.Status.NodeRef = clusterv1.MachineNodeReference{
					Name: node.Name,
				}
			}
		}
	}

	if !machine.Status.NodeRef.IsDefined() {
		// Cannot delete something that doesn't exist.
		return errNilNodeRef
	}

	// controlPlaneRef is an optional field in the Cluster so skip the external
	// managed control plane check if it is nil
	if cluster.Spec.ControlPlaneRef.IsDefined() {
		controlPlane, err := external.GetObjectFromContractVersionedRef(ctx, r.Client, cluster.Spec.ControlPlaneRef, cluster.Namespace)
		if apierrors.IsNotFound(err) {
			// If control plane object in the reference does not exist, log and skip check for
			// external managed control plane
			log.Error(err, "Control plane object specified in cluster spec.controlPlaneRef does not exist", cluster.Spec.ControlPlaneRef.Kind, klog.KRef(cluster.Namespace, cluster.Spec.ControlPlaneRef.Name))
		} else {
			if err != nil {
				// If any other error occurs when trying to get the control plane object,
				// return the error so we can retry
				return err
			}

			// Return early if the object referenced by controlPlaneRef is being deleted.
			if !controlPlane.GetDeletionTimestamp().IsZero() {
				return errControlPlaneIsBeingDeleted
			}

			// Check if the ControlPlane is externally managed (AKS, EKS, GKE, etc)
			// and skip the following section if control plane is externally managed
			// because there will be no control plane nodes registered
			if util.IsExternalManagedControlPlane(controlPlane) {
				return nil
			}
		}
	}

	// Get all of the active machines that belong to this cluster.
	machines, err := collections.GetFilteredMachinesForCluster(ctx, r.Client, cluster, collections.ActiveMachines)
	if err != nil {
		return err
	}

	// Whether or not it is okay to delete the NodeRef depends on the
	// number of remaining control plane members and whether or not this
	// machine is one of them.
	numControlPlaneMachines := len(machines.Filter(collections.ControlPlaneMachines(cluster.Name)))
	if numControlPlaneMachines == 0 {
		// Do not delete the NodeRef if there are no remaining members of
		// the control plane.
		return errNoControlPlaneNodes
	}
	// Otherwise it is okay to delete the NodeRef.
	return nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L887–982: drainNode" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L887-L982)

```go
func (r *Reconciler) drainNode(ctx context.Context, s *scope) (ctrl.Result, error) {
	cluster := s.cluster
	machine := s.machine
	nodeName := s.machine.Status.NodeRef.Name

	log := ctrl.LoggerFrom(ctx, "Node", klog.KRef("", nodeName))
	ctx = ctrl.LoggerInto(ctx, log)

	remoteClient, err := r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
	if err != nil {
		return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to drain Node %s", nodeName)
	}

	node := &corev1.Node{}
	if err := remoteClient.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			// If an admin deletes the node directly, we'll end up here.
			log.Info("Could not find Node from Machine.status.nodeRef, skipping Node drain.")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, pkgerrors.Wrapf(err, "unable to get Node %s", nodeName)
	}

	drainer := &drain.Helper{
		Client:             r.Client,
		RemoteClient:       remoteClient,
		GracePeriodSeconds: -1,
	}

	if noderefutil.IsNodeUnreachable(node) {
		// Kubelet is unreachable, pods will never disappear.

		// SkipWaitForDeleteTimeoutSeconds ensures the drain completes
		// even if pod objects are not deleted.
		drainer.SkipWaitForDeleteTimeoutSeconds = 1

		// kube-apiserver sets the `deletionTimestamp` to a future date computed using the grace period.
		// We are effectively waiting for GracePeriodSeconds + SkipWaitForDeleteTimeoutSeconds.
		// Override the grace period of pods to reduce the time needed to skip them.
		drainer.GracePeriodSeconds = 1

		// Our drain code still respects PDBs when evicting Pods, but that does not mean they are respected
		// in general by the entire system.
		// When a Node becomes unreachable the following happens:
		// * node.kubernetes.io/unreachable:NoExecute taint is set on the Node
		// * taint manager will evict Pods immediately because of the NoExecute taint (without respecting PDBs)
		//   * https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#concepts
		//     "NoExecute": "Pods that do not tolerate the taint are evicted immediately""
		// * our drain code will now ignore the Pods (as they quickly have a deletionTimestamp older than 2 seconds)
		log.V(3).Info("Node is unreachable, draining will use 1s GracePeriodSeconds and will ignore all Pods that have a deletionTimestamp > 1s old")
	}

	if err := drainer.CordonNode(ctx, node); err != nil {
		// Machine will be re-reconciled after a cordon failure.
		return ctrl.Result{}, pkgerrors.Wrapf(err, "failed to cordon Node %s", node.Name)
	}

	podDeleteList, err := drainer.GetPodsForEviction(ctx, cluster, machine, nodeName)
	if err != nil {
		return ctrl.Result{}, err
	}

	podsToBeDrained := podDeleteList.Pods()
	drainDuration := time.Since(machine.Status.Deletion.NodeDrainStartTime.Time).Truncate(time.Second / 10)
	if len(podsToBeDrained) == 0 {
		log.Info("Drain completed", "duration", drainDuration)
		return ctrl.Result{}, nil
	}

	evictionResult := drainer.EvictPods(ctx, podDeleteList)

	if evictionResult.DrainCompleted() {
		log.Info("Drain completed, remaining Pods on the Node have been evicted", "duration", drainDuration)
		return ctrl.Result{}, nil
	}

	// Slow down the reconcile frequency, because Node drain is a slow process.
	r.controller.DeferNextReconcileForObject(machine, time.Now().Add(drainRetryInterval))

	conditionMessage := evictionResult.ConditionMessage(machine.Status.Deletion.NodeDrainStartTime)
	v1beta1conditions.MarkFalse(machine, clusterv1.DrainingSucceededV1Beta1Condition, clusterv1.DrainingV1Beta1Reason, clusterv1.ConditionSeverityInfo, "%s", conditionMessage)
	s.deletingReason = clusterv1.MachineDeletingDrainingNodeReason
	s.deletingMessage = conditionMessage
	podsFailedEviction := []*corev1.Pod{}
	for _, p := range evictionResult.PodsFailedEviction {
		podsFailedEviction = append(podsFailedEviction, p...)
	}
	log.Info(fmt.Sprintf("Drain not completed yet, requeuing in %s", drainRetryInterval),
		"podsFailedEviction", drain.PodListToString(podsFailedEviction, 5),
		"podsWithDeletionTimestamp", drain.PodListToString(evictionResult.PodsDeletionTimestampSet, 5),
		"podsToTriggerEvictionLater", drain.PodListToString(evictionResult.PodsToTriggerEvictionLater, 5),
		"podsToWaitCompletedNow", drain.PodListToString(evictionResult.PodsToWaitCompletedNow, 5),
		"podsToWaitCompletedLater", drain.PodListToString(evictionResult.PodsToWaitCompletedLater, 5),
	)
	return ctrl.Result{RequeueAfter: drainRetryInterval}, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L1097–1113: reconcileDeleteInfrastructure" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L1097-L1113)

```go
func (r *Reconciler) reconcileDeleteInfrastructure(ctx context.Context, s *scope) (bool, error) {
	if s.infraMachine == nil && s.infraMachineIsNotFound {
		v1beta1conditions.MarkFalse(s.machine, clusterv1.InfrastructureReadyV1Beta1Condition, clusterv1.DeletedV1Beta1Reason, clusterv1.ConditionSeverityInfo, "")
		return true, nil
	}

	if s.infraMachine != nil && s.infraMachine.GetDeletionTimestamp().IsZero() {
		// Note: Delete via Unstructured because r.Client does not have the InfraMachine type in its schema.
		if err := r.Client.Delete(ctx, contractapi.ToUnstructuredForDelete(s.infraMachineGVK, s.infraMachine)); err != nil && !apierrors.IsNotFound(err) {
			return false, pkgerrors.Wrapf(err,
				"failed to delete %v %q for Machine %q in namespace %q",
				s.infraMachineGVK.Kind, s.infraMachine.GetName(), s.machine.Name, s.machine.Namespace)
		}
	}

	return false, nil
}
```

{{< /details >}}

{{< details summary="`machine_controller.go` L1061–1077: deleteNode" >}}

[v1.15.0 on GitHub](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L1061-L1077)

```go
func (r *Reconciler) deleteNode(ctx context.Context, cluster *clusterv1.Cluster, name string) error {
	remoteClient, err := r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
	if err != nil {
		return pkgerrors.Wrapf(err, "failed deleting Node because connection to the workload cluster is down")
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
	}

	if err := remoteClient.Delete(ctx, node); err != nil {
		return pkgerrors.Wrapf(err, "error deleting node %s", name)
	}
	return nil
}
```

{{< /details >}}

When the Machine has a deletion timestamp, `Reconcile` runs `alwaysReconcile` first and `reconcileDelete` after it. The normal steps matter here too: they read the InfraMachine, the bootstrap config and the Node into `scope`, and `reconcileDelete` needs all three. `reconcileDelete` is a sequence. A step that isn't finished returns, and the next pass starts again from the top.

1. **Is deleting the Node allowed?** `isDeleteNodeAllowed` says no if the Cluster or its control plane is being deleted, if there is no `nodeRef` (it tries one last lookup by `providerID` first), or if no active control plane Machines are left. If the answer is no, steps 2–4 and 8 are skipped. A control plane that sets `status.externalManagedControlPlane` skips the control plane count, because its Nodes aren't Machines. Kamaji sets it, and both of my KamajiControlPlanes report it, so my workers do get drained and their Nodes deleted.
2. **Pre-drain hooks.** While the Machine has an annotation starting with `pre-drain.delete.hook.machine.cluster.x-k8s.io`, wait. Whoever added it removes it when they are done.
3. **Drain.** Cordon the Node and evict its Pods, respecting PodDisruptionBudgets, and check again every 20 seconds until it's empty. If the Node is unreachable, Pods that are already terminating are ignored, because their kubelet will never confirm it. The drain is skipped with the `machine.cluster.x-k8s.io/exclude-node-draining` annotation, once `nodeDrainTimeoutSeconds` has passed (no limit by default), or if the InfraMachine is gone or already being deleted.
4. **Volumes.** Wait until the volumes are detached from the Node. The escape hatches are the same kind: `machine.cluster.x-k8s.io/exclude-wait-for-node-volume-detach` and `nodeVolumeDetachTimeoutSeconds`.
5. **Pre-terminate hooks.** The same as pre-drain, with `pre-terminate.delete.hook.machine.cluster.x-k8s.io`. KCP uses one to remove the etcd member only after the drain and the volume detach.
6. **Infrastructure.** Delete the InfraMachine (for me, the ProxmoxMachine) and wait until it's gone. The provider's own finalizer deletes the VM first.
7. **Bootstrap config.** Delete it and wait.
8. **Node.** Delete the Node from the workload cluster, only now that the infrastructure is gone (the comment links issue #2565). If that fails, retry until `nodeDeletionTimeoutSeconds` (10 seconds by default) runs out, then move on without it.
9. **Finalizer.** Remove it. The deferred patch writes that, and the API server deletes the Machine.

Each step leaves a trace while it waits. `status.deletion` records when the drain, the volume detach and each hook wait started, and the `Deleting` condition's reason says which step it is on: `WaitingForPreDrainHook`, `DrainingNode`, `WaitingForVolumeDetach`, `WaitingForPreTerminateHook`, `WaitingForInfrastructureDeletion`, `WaitingForBootstrapDeletion` or `DeletingNode`. So `kubectl describe machine` shows where a stuck deletion is stuck.
