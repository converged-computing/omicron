WITH
  sled_targets
    AS (
      SELECT
        sled.id AS sled_id,
        sled.usable_hardware_threads AS usable_hardware_threads,
        CAST(COALESCE(sum(CAST(sled_resource_vmm.hardware_threads AS INT8)), 0) AS INT8)
          AS reserved_hardware_threads,
        sled.usable_physical_ram AS usable_physical_ram,
        CAST(COALESCE(sum(CAST(sled_resource_vmm.rss_ram AS INT8)), 0) AS INT8) AS reserved_rss_ram,
        sled.reservoir_size AS reservoir_size,
        CAST(COALESCE(sum(CAST(sled_resource_vmm.reservoir_ram AS INT8)), 0) AS INT8)
          AS reserved_reservoir_ram
      FROM
        sled
        JOIN rendezvous_sled_bp_availability AS sled_bp_avail ON
            sled_bp_avail.sled_id = sled.id AND sled_bp_avail.bp_availability = 'available'
        LEFT JOIN sled_resource_vmm ON sled_resource_vmm.sled_id = sled.id
      WHERE
        sled.time_deleted IS NULL
        AND sled.sled_policy = 'in_service'
        AND sled.sled_state = 'active'
        AND sled.cpu_family = ANY ($1)
      GROUP BY
        sled.id
      HAVING
        COALESCE(sum(CAST(sled_resource_vmm.hardware_threads AS INT8)), 0) + $2
        <= sled.usable_hardware_threads
        AND COALESCE(sum(CAST(sled_resource_vmm.rss_ram AS INT8)), 0) + $3
          <= sled.usable_physical_ram
        AND COALESCE(sum(CAST(sled_resource_vmm.reservoir_ram AS INT8)), 0) + $4
          <= sled.reservoir_size
    ),
  our_aa_groups
    AS (SELECT group_id FROM anti_affinity_group_instance_membership WHERE instance_id = $5),
  other_aa_instances
    AS (
      SELECT
        anti_affinity_group_instance_membership.group_id, instance_id
      FROM
        anti_affinity_group_instance_membership
        JOIN our_aa_groups ON
            anti_affinity_group_instance_membership.group_id = our_aa_groups.group_id
      WHERE
        instance_id != $6
    ),
  other_aa_instances_by_policy
    AS (
      SELECT
        policy, instance_id
      FROM
        other_aa_instances
        JOIN anti_affinity_group ON
            anti_affinity_group.id = other_aa_instances.group_id
            AND anti_affinity_group.failure_domain = 'sled'
      WHERE
        anti_affinity_group.time_deleted IS NULL
    ),
  aa_policy_and_sleds
    AS (
      SELECT
        DISTINCT policy, sled_id
      FROM
        other_aa_instances_by_policy
        JOIN sled_resource_vmm ON
            sled_resource_vmm.instance_id = other_aa_instances_by_policy.instance_id
    ),
  our_a_groups AS (SELECT group_id FROM affinity_group_instance_membership WHERE instance_id = $7),
  other_a_instances
    AS (
      SELECT
        affinity_group_instance_membership.group_id, instance_id
      FROM
        affinity_group_instance_membership
        JOIN our_a_groups ON affinity_group_instance_membership.group_id = our_a_groups.group_id
      WHERE
        instance_id != $8
    ),
  other_a_instances_by_policy
    AS (
      SELECT
        policy, instance_id
      FROM
        other_a_instances
        JOIN affinity_group ON
            affinity_group.id = other_a_instances.group_id
            AND affinity_group.failure_domain = 'sled'
      WHERE
        affinity_group.time_deleted IS NULL
    ),
  a_policy_and_sleds
    AS (
      SELECT
        DISTINCT policy, sled_id
      FROM
        other_a_instances_by_policy
        JOIN sled_resource_vmm ON
            sled_resource_vmm.instance_id = other_a_instances_by_policy.instance_id
    ),
  sleds_with_space
    AS (
      SELECT
        s.sled_id,
        a.policy AS a_policy,
        aa.policy AS aa_policy,
        s.usable_hardware_threads,
        s.reserved_hardware_threads,
        s.usable_physical_ram,
        s.reserved_rss_ram,
        s.reservoir_size,
        s.reserved_reservoir_ram
      FROM
        sled_targets AS s
        LEFT JOIN a_policy_and_sleds AS a ON a.sled_id = s.sled_id
        LEFT JOIN aa_policy_and_sleds AS aa ON aa.sled_id = s.sled_id
    ),
  sleds_without_space
    AS (
      SELECT
        sled_id,
        policy AS a_policy,
        NULL AS aa_policy,
        CAST(NULL AS INT8) AS usable_hardware_threads,
        CAST(NULL AS INT8) AS reserved_hardware_threads,
        CAST(NULL AS INT8) AS usable_physical_ram,
        CAST(NULL AS INT8) AS reserved_rss_ram,
        CAST(NULL AS INT8) AS reservoir_size,
        CAST(NULL AS INT8) AS reserved_reservoir_ram
      FROM
        a_policy_and_sleds
      WHERE
        a_policy_and_sleds.sled_id NOT IN (SELECT sled_id FROM sleds_with_space)
    )
SELECT
  sled_id,
  true,
  a_policy,
  aa_policy,
  usable_hardware_threads,
  reserved_hardware_threads,
  usable_physical_ram,
  reserved_rss_ram,
  reservoir_size,
  reserved_reservoir_ram
FROM
  sleds_with_space
UNION
  SELECT
    sled_id,
    false,
    a_policy,
    aa_policy,
    usable_hardware_threads,
    reserved_hardware_threads,
    usable_physical_ram,
    reserved_rss_ram,
    reservoir_size,
    reserved_reservoir_ram
  FROM
    sleds_without_space
