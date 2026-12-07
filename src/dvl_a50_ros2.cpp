#include <algorithm>
#include <atomic>
#include <exception>
#include <string>
#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <cmath>
#include <map>
#include <future>
#include <mutex>

#include <rclcpp/rclcpp.hpp>
#include <rclcpp/executors/multi_threaded_executor.hpp>
#include <rclcpp/publisher.hpp>
#include <rclcpp_lifecycle/lifecycle_node.hpp>
#include <rclcpp_lifecycle/lifecycle_publisher.hpp>

#include <std_srvs/srv/trigger.hpp>
#include <geometry_msgs/msg/pose_with_covariance_stamped.hpp>
#include <nav_msgs/msg/odometry.hpp>
#include <tf2_geometry_msgs/tf2_geometry_msgs.hpp>
#include <marine_acoustic_msgs/msg/dvl.hpp>

#include "dvl_a50/dvl_a50.hpp"

namespace {

/** Serialise JSON for logging without throwing on invalid UTF-8 (strict dump() → type_error.316). */
std::string json_dump_safe(const nlohmann::json & j)
{
    try {
        return j.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
    } catch (const std::exception & ex) {
        return std::string("<json dump failed: ") + ex.what() + ">";
    }
}

/** Safe numeric read for Water Linked JSON fields (avoids throws on bad types). */
double wl_json_double(const nlohmann::json & j, double fallback = 0.0)
{
    try {
        if (j.is_number()) {
            return j.get<double>();
        }
    } catch (const std::exception &) {
    }
    return fallback;
}

}  // namespace

using namespace dvl_a50;


class DvlA50Node : public rclcpp_lifecycle::LifecycleNode
{
public:
    DvlA50Node(std::string name)
    : rclcpp_lifecycle::LifecycleNode(name)
    {
        // Separate groups so the wall timer (publish/receive) can run while a service waits on
        // a TCP reply — required even with MultiThreadedExecutor (default = one mutual group).
        cb_group_dvl_io_ = this->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
        cb_group_services_ = this->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);

        this->declare_parameter<std::string>("ip_address", "192.168.194.95");
        this->declare_parameter<std::string>("frame", "dvl_a50_link");
        this->declare_parameter<double>("rate", 30.0);
        this->declare_parameter<bool>("enable_on_activate", false);
        this->declare_parameter<int>("speed_of_sound", 1500);
        this->declare_parameter<bool>("led_enabled", true);
        this->declare_parameter<int>("mountig_rotation_offset", 0);
        this->declare_parameter<std::string>("range_mode", "auto");
        // Policy (Water Linked JSON): prefer nested 3×3 covariance; else flat-9; else nonnegative
        // scalar diagonal; else diag(fom²) per protocol (fom = figure of merit, m/s); else defaults.
        // See https://docs.waterlinked.com/dvl/dvl-protocol/
        this->declare_parameter<double>("velocity_covariance_fallback_var_xy", 1.0);
        this->declare_parameter<double>("velocity_covariance_fallback_var_z", 4.0);
        // Dead-reckoning pose diagonal when std missing/unparsable (interpreted like driver: per-axis entry)
        this->declare_parameter<double>("dead_reckoning_pose_covariance_fallback", 100.0);
        // If false, do not publish dvl/odometry when a dead-reckoning JSON arrives (stamp uses ts,
        // often behind time_of_validity → negative consecutive Δt and redundant twist for the EKF).
        // dvl/dead_reckoning is still published; only the second odometry publish is skipped.
        this->declare_parameter<bool>("publish_odometry_on_dead_reckoning", true);

        // speed_of_sound can be changed at runtime (`ros2 param set <node> speed_of_sound 1421`): the new value
        // is sent to the DVL at once (set_config); before on_configure it is only stored and sent there.
        // Used by the water sound-speed node (typed / Keller water temperature).
        param_cb_handle_ = this->add_on_set_parameters_callback(
            std::bind(&DvlA50Node::on_set_parameters, this, std::placeholders::_1));

        // Some information won't change, so we can fill it in here. 
        velocity_report.velocity_mode = marine_acoustic_msgs::msg::Dvl::DVL_MODE_BOTTOM;
        velocity_report.dvl_type = marine_acoustic_msgs::msg::Dvl::DVL_TYPE_PISTON;

        // Each beam points 22.5° away from the center, LED pointing forward. 
        // Transducers are rotated 45° around Z.
        // Beam 1 (+135° from X)
        velocity_report.beam_unit_vec[0].x = -0.6532814824381883;
        velocity_report.beam_unit_vec[0].y =  0.6532814824381883;
        velocity_report.beam_unit_vec[0].z =  0.38268343236508984;

        // Beam 2 (-135° from X)
        velocity_report.beam_unit_vec[1].x = -0.6532814824381883;
        velocity_report.beam_unit_vec[1].y = -0.6532814824381883;
        velocity_report.beam_unit_vec[1].z =  0.38268343236508984;

        // Beam 3 (-45° from X)
        velocity_report.beam_unit_vec[2].x =  0.6532814824381883;
        velocity_report.beam_unit_vec[2].y = -0.6532814824381883;
        velocity_report.beam_unit_vec[2].z =  0.38268343236508984;

        // Beam 4 (+45° from X)
        velocity_report.beam_unit_vec[3].x =  0.6532814824381883;
        velocity_report.beam_unit_vec[3].y =  0.6532814824381883;
        velocity_report.beam_unit_vec[3].z =  0.38268343236508984;
    }

    ~DvlA50Node()
    {}

    CallbackReturn on_configure(const rclcpp_lifecycle::State& state)
    {
        // Parameters
        std::string ip_address = this->get_parameter("ip_address").as_string();
        frame_ = this->get_parameter("frame").as_string();
        rate = this->get_parameter("rate").as_double();
        RCLCPP_INFO(get_logger(), "Connecting to DVL A50 at %s", ip_address.c_str());

        int success = dvl.connect(ip_address, false);
        if (success != 0)
        {
            RCLCPP_ERROR(get_logger(), "Connection failed with error code %i", success);
            return CallbackReturn::FAILURE;
        }

        // Configure
        enable_on_activate = this->get_parameter("enable_on_activate").as_bool();
        int speed_of_sound = this->get_parameter("speed_of_sound").as_int();
        bool led_enabled = this->get_parameter("led_enabled").as_bool();
        int mountig_rotation_offset = this->get_parameter("mountig_rotation_offset").as_int();
        std::string range_mode = this->get_parameter("range_mode").as_string();
        
        dvl.configure(speed_of_sound, false, led_enabled, mountig_rotation_offset, range_mode);

        vel_cov_fb_xy_ = this->get_parameter("velocity_covariance_fallback_var_xy").as_double();
        vel_cov_fb_z_ = this->get_parameter("velocity_covariance_fallback_var_z").as_double();
        dr_pose_cov_fb_ = this->get_parameter("dead_reckoning_pose_covariance_fallback").as_double();
        publish_odometry_on_dead_reckoning_ =
            this->get_parameter("publish_odometry_on_dead_reckoning").as_bool();
        RCLCPP_INFO(
            get_logger(),
            "publish_odometry_on_dead_reckoning=%s",
            publish_odometry_on_dead_reckoning_ ? "true" : "false");

        // Set some values from parameters that won't change
        sound_speed_.store(speed_of_sound);
        velocity_report.sound_speed = speed_of_sound;
        connected_.store(true);
        velocity_report.header.frame_id = frame_;
        dead_reckoning_report.header.frame_id = frame_;
        odometry.header.frame_id = frame_;
        // Twist from the DVL is in the sensor frame (same as static_tf child, e.g. dvl_a50_link).
        odometry.child_frame_id = frame_;
        RCLCPP_INFO(
            get_logger(),
            "DVL odometry header.frame_id and child_frame_id set to \"%s\"",
            frame_.c_str());
        
        // Publishers
        velocity_pub = this->create_publisher<marine_acoustic_msgs::msg::Dvl>("dvl/velocity", 10);
        dead_reckoning_pub = this->create_publisher<geometry_msgs::msg::PoseWithCovarianceStamped>("dvl/dead_reckoning", 10);
        odometry_pub = this->create_publisher<nav_msgs::msg::Odometry>("dvl/odometry", 10);

        return CallbackReturn::SUCCESS;
    }

    CallbackReturn on_activate(const rclcpp_lifecycle::State& state)
    {
        LifecycleNode::on_activate(state);

        // configure() and connect() intentionally left acoustic_enabled false until here.
        dvl.set_acoustic_enabled(enable_on_activate);
        RCLCPP_INFO(
            get_logger(),
            "Lifecycle activate: requested DVL acoustic_enabled=%s (ROS param enable_on_activate)",
            enable_on_activate ? "true" : "false");

        velocity_pub->on_activate();
        dead_reckoning_pub->on_activate();
        odometry_pub->on_activate();
        
        // Services
        const auto srv_qos = rmw_qos_profile_services_default;
        enable_srv = this->create_service<std_srvs::srv::Trigger>(
            "enable",
            bind(&DvlA50Node::srv_send_param<bool>, this, "acoustic_enabled", true, std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        disable_srv = this->create_service<std_srvs::srv::Trigger>(
            "disable",
            bind(&DvlA50Node::srv_send_param<bool>, this, "acoustic_enabled", false, std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        get_config_srv = this->create_service<std_srvs::srv::Trigger>(
            "get_config",
            bind(&DvlA50Node::srv_send_command, this, "get_config", std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        calibrate_gyro_srv = this->create_service<std_srvs::srv::Trigger>(
            "calibrate_gyro",
            bind(&DvlA50Node::srv_send_command, this, "calibrate_gyro", std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        reset_dead_reckoning_srv = this->create_service<std_srvs::srv::Trigger>(
            "reset_dead_reckoning",
            bind(&DvlA50Node::srv_send_command, this, "reset_dead_reckoning", std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        trigger_ping_srv = this->create_service<std_srvs::srv::Trigger>(
            "trigger_ping",
            bind(&DvlA50Node::srv_send_command, this, "trigger_ping", std::placeholders::_1, std::placeholders::_2),
            srv_qos,
            cb_group_services_);

        // Start reading data
        RCLCPP_INFO(get_logger(), "Starting to receive reports at <= %f Hz", rate);
        timer = this->create_wall_timer(
            std::chrono::duration<double>(1. / rate),
            std::bind(&DvlA50Node::publish, this),
            cb_group_dvl_io_);

        return CallbackReturn::SUCCESS;
    }

    CallbackReturn on_deactivate(const rclcpp_lifecycle::State& state)
    {
        LifecycleNode::on_deactivate(state);
        RCLCPP_INFO(get_logger(), "Stopping report reception");

        // Stop reading data
        dvl.set_acoustic_enabled(false);
        timer->cancel();

        velocity_pub->on_deactivate();
        dead_reckoning_pub->on_deactivate();
        odometry_pub->on_deactivate();

        return CallbackReturn::SUCCESS;
    }

    CallbackReturn on_cleanup(const rclcpp_lifecycle::State& state)
    {
        connected_.store(false);
        dvl.disconnect();
        timer.reset();

        velocity_pub.reset();
        dead_reckoning_pub.reset();
        odometry_pub.reset();

        get_config_srv.reset();
        calibrate_gyro_srv.reset();
        reset_dead_reckoning_srv.reset();

        return CallbackReturn::SUCCESS;
    }

    CallbackReturn on_shutdown(const rclcpp_lifecycle::State& state)
    {
        return CallbackReturn::SUCCESS;
    }


    void publish()
    {
        try {
        DvlA50::Message res = dvl.receive();

        if (res.contains("response_to"))
        {
            // Command response
            std::string trigger = res["response_to"];

            // Always print the result
            if (res["success"])
            {
                RCLCPP_INFO(
                    get_logger(), "%s success: %s", trigger.c_str(),
                    json_dump_safe(res["result"]).c_str());
            }
            else
            {
                RCLCPP_ERROR(
                    get_logger(), "%s failed: %s", trigger.c_str(),
                    json_dump_safe(res["error_message"]).c_str());
            }

            // Check if we have a pending service call for this command and release it
            {
                std::lock_guard<std::mutex> lock(pending_service_calls_mutex_);
                auto pending_it = pending_service_calls.find(trigger);
                if (pending_it != pending_service_calls.end())
                {
                    pending_it->second.set_value(res);
                    pending_service_calls.erase(pending_it);
                }
            }
        }
        else if(res.contains("altitude"))
        {
            // Velocity report
            velocity_report.header.stamp = rclcpp::Time(uint64_t(res["time_of_validity"]) * 1000);

            velocity_report.velocity.x = double(res["vx"]);
            velocity_report.velocity.y = double(res["vy"]);
            velocity_report.velocity.z = double(res["vz"]);

            // Firmware variants: covariance may be 3x3, flat length-9, a scalar, or missing.
            // Indexing a number as [i][j] throws nlohmann::type_error and can kill the node.
            fill_velocity_covariance_from_json(res);

            double current_altitude = double(res["altitude"]);
            if(current_altitude >= 0.0 && res["velocity_valid"])
            {
                velocity_report.altitude = current_altitude;
            }

            velocity_report.course_gnd = std::atan2(velocity_report.velocity.y, velocity_report.velocity.x);
            velocity_report.speed_gnd = std::sqrt(velocity_report.velocity.x * velocity_report.velocity.x + velocity_report.velocity.y * velocity_report.velocity.y);

            velocity_report.beam_ranges_valid = true;
            velocity_report.beam_velocities_valid = res["velocity_valid"];

            velocity_report.num_good_beams = 0;
            if (res["transducers"].is_array() && res["transducers"].size() >= 4) {
                for (size_t beam = 0; beam < 4; beam++)
                {
                    const auto & td = res["transducers"][beam];
                    if (!td.is_object()) {
                        continue;
                    }
                    velocity_report.num_good_beams += bool(td["beam_valid"]);
                    // Dvl.msg uses per-beam std::array<*, 4>, not scalars.
                    velocity_report.range[beam] =
                        wl_json_double(td["distance"], velocity_report.range[beam]);
                    velocity_report.beam_quality[beam] = static_cast<float>(
                        wl_json_double(td["rssi"], velocity_report.beam_quality[beam]));
                    velocity_report.beam_velocity[beam] = static_cast<float>(
                        wl_json_double(td["velocity"], velocity_report.beam_velocity[beam]));
                }
            } else {
                RCLCPP_WARN_THROTTLE(
                    get_logger(), *get_clock(), 10000,
                    "DVL velocity report: transducers missing or not a 4-element array");
            }

            velocity_report.sound_speed = sound_speed_.load();  // may change at runtime (parameter callback)
            velocity_pub->publish(velocity_report);

            // Update the twist of the odometry
            odometry.header.stamp = velocity_report.header.stamp;
            odometry.twist.twist.linear.x = velocity_report.velocity.x;
            odometry.twist.twist.linear.y = velocity_report.velocity.y;
            odometry.twist.twist.linear.z = velocity_report.velocity.z;

            // Fill in the top left 3x3 of the 6x6 twist covariance matrix.
            // Could do this further up, but I prefer the clean separation over saving two tiny for loops.
            for (size_t i = 0; i < 3; i++)
            {
            for (size_t j = 0; j < 3; j++)
            {
                odometry.twist.covariance[i*6 + j] = velocity_report.velocity_covar[i*3 + j];
            }
            }

            stamp_odometry_frames_for_publish();
            odometry_pub->publish(odometry);
        }
        else if (res.contains("pitch"))
        {
            // Dead reckoning report
            dead_reckoning_report.header.stamp = rclcpp::Time(static_cast<uint64_t>(double(res["ts"])) * 1e9);

            dead_reckoning_report.pose.pose.position.x = double(res["x"]);
            dead_reckoning_report.pose.pose.position.y = double(res["y"]);
            dead_reckoning_report.pose.pose.position.z = double(res["z"]);

            const double dr_cov_diag = parse_dr_pose_covariance_diagonal(res);
            dead_reckoning_report.pose.covariance[0] = dr_cov_diag;
            dead_reckoning_report.pose.covariance[7] = dr_cov_diag;
            dead_reckoning_report.pose.covariance[14] = dr_cov_diag;

            tf2::Quaternion quat;
            quat.setRPY(double(res["roll"]), double(res["pitch"]), double(res["yaw"]));
            dead_reckoning_report.pose.pose.orientation = tf2::toMsg(quat);

            dead_reckoning_pub->publish(dead_reckoning_report);

            if (publish_odometry_on_dead_reckoning_) {
                odometry.header.stamp = dead_reckoning_report.header.stamp;
                odometry.pose = dead_reckoning_report.pose;
                stamp_odometry_frames_for_publish();
                odometry_pub->publish(odometry);
            } else {
                // Keep pose in sync for the next velocity-cycle odometry publish (twist-only users
                // still get an up-to-date pose field on dvl/odometry when stamp is time_of_validity).
                odometry.pose = dead_reckoning_report.pose;
                stamp_odometry_frames_for_publish();
            }
        }
        else
        {
            RCLCPP_WARN(
                get_logger(), "Received unexpected DVL response: %s", json_dump_safe(res).c_str());
        }
        } catch (const std::exception & e) {
            RCLCPP_ERROR_THROTTLE(
                get_logger(), *get_clock(), 2000,
                "DVL publish() exception (TCP/JSON): %s", e.what());
        }
    }


    static constexpr std::chrono::milliseconds k_service_reply_timeout{8000};

    bool wait_for_service_reply(
        const std::string & pending_key,
        std::future<DvlA50::Message> & future,
        DvlA50::Message & out,
        std_srvs::srv::Trigger::Response::SharedPtr res)
    {
        if (future.wait_for(k_service_reply_timeout) != std::future_status::ready) {
            {
                std::lock_guard<std::mutex> lock(pending_service_calls_mutex_);
                pending_service_calls.erase(pending_key);
            }
            res->success = false;
            res->message =
                "Timeout waiting for DVL TCP reply (no matching response_to within " +
                std::to_string(k_service_reply_timeout.count()) + " ms). "
                "Check link quality; garbage on the line prevents correlating commands.";
            RCLCPP_ERROR(get_logger(), "%s", res->message.c_str());
            return false;
        }
        out = future.get();
        return true;
    }

    void srv_send_command(
        std::string command,
        std_srvs::srv::Trigger::Request::SharedPtr req,
        std_srvs::srv::Trigger::Response::SharedPtr res)
    {
        std::promise<DvlA50::Message> promise;
        std::future<DvlA50::Message> future = promise.get_future();
        {
            std::lock_guard<std::mutex> lock(pending_service_calls_mutex_);
            pending_service_calls.insert(std::make_pair(command, std::move(promise)));
        }
        dvl.send_command(command);

        DvlA50::Message json_data;
        if (!wait_for_service_reply(command, future, json_data, res)) {
            return;
        }
        res->success = json_data["success"];
        if (res->success)
        {
            res->message = json_dump_safe(json_data["result"]);
        }
        else
        {
            res->message = json_dump_safe(json_data["error_message"]);
        }
    }

    template<typename T>
    void srv_send_param(
        std::string param,
        const T& value,
        std_srvs::srv::Trigger::Request::SharedPtr req,
        std_srvs::srv::Trigger::Response::SharedPtr res)
    {
        std::promise<DvlA50::Message> promise;
        std::future<DvlA50::Message> future = promise.get_future();
        {
            std::lock_guard<std::mutex> lock(pending_service_calls_mutex_);
            pending_service_calls.insert(std::make_pair("set_config", std::move(promise)));
        }
        dvl.set(param, value);

        DvlA50::Message json_data;
        if (!wait_for_service_reply("set_config", future, json_data, res)) {
            return;
        }
        res->success = json_data["success"];
        if (res->success)
        {
            res->message = json_dump_safe(json_data["result"]);
        }
        else
        {
            res->message = json_dump_safe(json_data["error_message"]);
        }
    }


private:
    /** Runtime parameter changes: only speed_of_sound is applied live (range 1300–1700 m/s). */
    rcl_interfaces::msg::SetParametersResult on_set_parameters(const std::vector<rclcpp::Parameter> & params)
    {
        rcl_interfaces::msg::SetParametersResult result;
        result.successful = true;
        for (const auto & p : params) {
            if (p.get_name() != "speed_of_sound") {
                continue;
            }
            if (p.get_type() != rclcpp::ParameterType::PARAMETER_INTEGER) {
                result.successful = false;
                result.reason = "speed_of_sound must be an integer (m/s)";
                return result;
            }
            const int64_t v = p.as_int();
            if (v < 1300 || v > 1700) {
                result.successful = false;
                result.reason = "speed_of_sound must be within 1300..1700 m/s";
                return result;
            }
            sound_speed_.store(static_cast<int>(v));
            if (connected_.load()) {
                // The reply ("response_to": "set_config") is logged by publish(); get_config verifies it.
                dvl.set_speed_of_sound(static_cast<int>(v));
                RCLCPP_INFO(get_logger(), "speed_of_sound -> %ld m/s sent to the DVL", static_cast<long>(v));
            } else {
                RCLCPP_INFO(get_logger(), "speed_of_sound -> %ld m/s stored (sent at configure)",
                            static_cast<long>(v));
            }
        }
        return result;
    }

    /** Last resort: parameterized diagonal variances (m/s)². */
    void apply_velocity_covariance_fallback(const char * reason)
    {
        std::fill(
            std::begin(velocity_report.velocity_covar),
            std::end(velocity_report.velocity_covar), 0.0);
        velocity_report.velocity_covar[0] = vel_cov_fb_xy_;
        velocity_report.velocity_covar[4] = vel_cov_fb_xy_;
        velocity_report.velocity_covar[8] = vel_cov_fb_z_;
        RCLCPP_DEBUG_THROTTLE(
            get_logger(), *get_clock(), 10000, "DVL velocity covariance default (%s): diag xy=%.4g z=%.4g",
            reason, vel_cov_fb_xy_, vel_cov_fb_z_);
    }

    /** Protocol: FOM is max velocity uncertainty (m/s); use fom² as variance on each axis. */
    bool try_velocity_covariance_from_fom(const DvlA50::Message& res)
    {
        if (!res.contains("fom") || res["fom"].is_null() || !res["fom"].is_number()) {
            return false;
        }
        const double fom = res["fom"].get<double>();
        if (!std::isfinite(fom) || fom < 0.0) {
            return false;
        }
        const double v = fom * fom;
        std::fill(
            std::begin(velocity_report.velocity_covar),
            std::end(velocity_report.velocity_covar), 0.0);
        velocity_report.velocity_covar[0] = v;
        velocity_report.velocity_covar[4] = v;
        velocity_report.velocity_covar[8] = v;
        RCLCPP_DEBUG_THROTTLE(
            get_logger(), *get_clock(), 10000,
            "DVL velocity covariance from fom² (fom=%.6g m/s)", fom);
        return true;
    }

    /**
     * Policy: 3×3 nested (primary) → flat 9 → nonnegative scalar diagonal → fom² → defaults.
     * Never throws out of this function; throttled warnings on malformed input.
     */
    void fill_velocity_covariance_from_json(const DvlA50::Message& res)
    {
        std::fill(
            std::begin(velocity_report.velocity_covar),
            std::end(velocity_report.velocity_covar), 0.0);

        try {
            if (res.contains("covariance") && !res["covariance"].is_null()) {
                const auto& cov_json = res["covariance"];

                // 1) Primary: nested 3×3 (Water Linked json_v3.1 example format)
                if (cov_json.is_array() && cov_json.size() == 3 && cov_json.at(0).is_array()) {
                    bool ok3x3 = true;
                    for (size_t i = 0; i < 3 && ok3x3; ++i) {
                        if (!cov_json.at(i).is_array() || cov_json.at(i).size() < 3) {
                            ok3x3 = false;
                        }
                    }
                    if (ok3x3) {
                        for (size_t i = 0; i < 3; ++i) {
                            for (size_t j = 0; j < 3; ++j) {
                                velocity_report.velocity_covar[i * 3 + j] =
                                    cov_json.at(i).at(j).get<double>();
                            }
                        }
                        return;
                    }
                }

                // 2) Compatibility: flat length-9 row-major
                if (cov_json.is_array() && cov_json.size() == 9) {
                    for (size_t k = 0; k < 9; ++k) {
                        velocity_report.velocity_covar[k] = cov_json.at(k).get<double>();
                    }
                    return;
                }
                if (cov_json.is_array() && cov_json.size() > 9) {
                    RCLCPP_WARN_THROTTLE(
                        get_logger(), *get_clock(), 10000,
                        "DVL covariance: flat array length %zu > 9, using first 9 entries",
                        cov_json.size());
                    for (size_t k = 0; k < 9; ++k) {
                        velocity_report.velocity_covar[k] = cov_json.at(k).get<double>();
                    }
                    return;
                }

                // 3) Scalar nonnegative → diagonal (variances)
                if (cov_json.is_number()) {
                    const double v = cov_json.get<double>();
                    if (std::isfinite(v) && v >= 0.0) {
                        velocity_report.velocity_covar[0] = v;
                        velocity_report.velocity_covar[4] = v;
                        velocity_report.velocity_covar[8] = v;
                        RCLCPP_DEBUG_THROTTLE(
                            get_logger(), *get_clock(), 10000,
                            "DVL covariance: nonnegative scalar diagonal variances");
                        return;
                    }
                    RCLCPP_WARN_THROTTLE(
                        get_logger(), *get_clock(), 10000,
                        "DVL covariance: scalar invalid (negative or non-finite), trying fom / default");
                }

                if (cov_json.is_array()) {
                    RCLCPP_WARN_THROTTLE(
                        get_logger(), *get_clock(), 10000,
                        "DVL covariance: array shape not 3×3 or length 9, trying fom / default");
                } else if (!cov_json.is_number()) {
                    RCLCPP_WARN_THROTTLE(
                        get_logger(), *get_clock(), 10000,
                        "DVL covariance: unsupported JSON type, trying fom / default");
                }
            }

            // 4) Fallback: fom² on diagonal (documented link between fom and covariance)
            if (try_velocity_covariance_from_fom(res)) {
                return;
            }

            // 5) Parameterized conservative default
            apply_velocity_covariance_fallback(
                res.contains("covariance") ? "no usable covariance" : "covariance missing");
        } catch (const std::exception& e) {
            RCLCPP_WARN_THROTTLE(
                get_logger(), *get_clock(), 10000,
                "DVL covariance parse error: %s — trying fom / default", e.what());
            std::fill(
                std::begin(velocity_report.velocity_covar),
                std::end(velocity_report.velocity_covar), 0.0);
            if (try_velocity_covariance_from_fom(res)) {
                return;
            }
            apply_velocity_covariance_fallback("exception after fom");
        }
    }

    /** Keep TF headers on every odometry publish (EKF / robot_localization expect child_frame_id). */
    void stamp_odometry_frames_for_publish()
    {
        odometry.header.frame_id = frame_;
        odometry.child_frame_id = frame_;
    }

    /** Same convention as original driver: value from JSON `std` on pose diagonal, or conservative fallback. */
    double parse_dr_pose_covariance_diagonal(const DvlA50::Message& res)
    {
        if (!res.contains("std") || res["std"].is_null()) {
            return dr_pose_cov_fb_;
        }
        try {
            const auto& s = res["std"];
            if (s.is_number()) {
                return s.get<double>();
            }
            if (s.is_array() && !s.empty()) {
                return s.at(0).get<double>();
            }
        } catch (const std::exception&) {
        }
        return dr_pose_cov_fb_;
    }

    DvlA50 dvl;

    double rate;
    std::string frame_;
    bool enable_on_activate;
    double vel_cov_fb_xy_{1.0};
    double vel_cov_fb_z_{4.0};
    double dr_pose_cov_fb_{100.0};
    bool publish_odometry_on_dead_reckoning_{true};

    marine_acoustic_msgs::msg::Dvl velocity_report;
    geometry_msgs::msg::PoseWithCovarianceStamped dead_reckoning_report;
    nav_msgs::msg::Odometry odometry;

    // Promises for in-flight service calls; completed from publish() when response_to matches.
    std::map<std::string, std::promise<DvlA50::Message>> pending_service_calls;
    std::mutex pending_service_calls_mutex_;

    rclcpp::CallbackGroup::SharedPtr cb_group_dvl_io_;
    rclcpp::CallbackGroup::SharedPtr cb_group_services_;

    rclcpp::node_interfaces::OnSetParametersCallbackHandle::SharedPtr param_cb_handle_;
    std::atomic<int> sound_speed_{1500};
    std::atomic<bool> connected_{false};

    rclcpp::TimerBase::SharedPtr timer;
    rclcpp_lifecycle::LifecyclePublisher<marine_acoustic_msgs::msg::Dvl>::SharedPtr velocity_pub;
    rclcpp_lifecycle::LifecyclePublisher<geometry_msgs::msg::PoseWithCovarianceStamped>::SharedPtr dead_reckoning_pub;
    rclcpp_lifecycle::LifecyclePublisher<nav_msgs::msg::Odometry>::SharedPtr odometry_pub;

    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr enable_srv;
    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr disable_srv;
    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr get_config_srv;
    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr calibrate_gyro_srv;
    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr reset_dead_reckoning_srv;
    rclcpp::Service<std_srvs::srv::Trigger>::SharedPtr trigger_ping_srv;
};


int main(int argc, char * argv[])
{
    // force flush of the stdout buffer.
    // this ensures a correct sync of all prints
    // even when executed simultaneously within the launch file.
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);

    rclcpp::init(argc, argv);
    // Services block on futures fulfilled by the timer-driven publish(); a single-threaded
    // executor deadlocks (service callback holds the thread; publish never runs).
    rclcpp::executors::MultiThreadedExecutor exe(
        rclcpp::ExecutorOptions(), 4u);
    std::shared_ptr<DvlA50Node> node = std::make_shared<DvlA50Node>("dvl_a50");
    exe.add_node(node->get_node_base_interface());
    exe.spin();
    rclcpp::shutdown();
    return 0;
}
